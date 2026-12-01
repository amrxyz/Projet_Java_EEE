package com.example.philosophe;

import java.net.http.HttpClient;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Function;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.discovery.DiscoveryClient;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestClient;

import jakarta.annotation.PreDestroy;

// Partie 3.3 : les philosophes se parlent directement en REST (version distribuee du TP2).
// Les adresses des autres philosophes sont trouvees dans Eureka (TP Eureka).
@RestController
public class JetonController implements Jetons.Reseau {

    private final Jetons jetons;
    private final DiscoveryClient discoveryClient;
    private final int id, n;
    private final Map<Integer, RestClient> autres = new ConcurrentHashMap<>();
    // une file et un fil d'execution par destinataire : envois non bloquants, dans l'ordre
    private final Map<Integer, ExecutorService> files = new ConcurrentHashMap<>();

    public JetonController(Jetons jetons, DiscoveryClient discoveryClient,
                           @Value("${philo.id}") int id, @Value("${philo.nombre}") int n) {
        this.jetons = jetons;
        this.discoveryClient = discoveryClient;
        this.id = id;
        this.n = n;
        jetons.setReseau(this);
    }

    // --- messages recus ---
    @PostMapping("/jetons/demande")
    public void demande(@RequestBody Jetons.Demande d) { jetons.recevoirDemande(d); }

    @PostMapping("/jetons/fin")
    public void fin(@RequestBody Jetons.Demande d) { jetons.recevoirFin(d); }

    @PostMapping("/jetons/jeton/{f}/{numero}")
    public void jeton(@PathVariable int f, @PathVariable long numero) {
        System.out.println("Philosophe " + id + " recoit le jeton de la fourchette " + f);
        jetons.recevoirJeton(f, numero);
    }

    // --- messages envoyes ---
    public void diffuserDemande(Jetons.Demande d) { pourTous(c -> c.post().uri("/jetons/demande").body(d)); }

    public void diffuserFin(Jetons.Demande d) { pourTous(c -> c.post().uri("/jetons/fin").body(d)); }

    public void envoyerJeton(int dest, int f, long numero) {
        envoyer(dest, c -> c.post().uri("/jetons/jeton/" + f + "/" + numero));
    }

    private void pourTous(Function<RestClient, RestClient.RequestHeadersSpec<?>> message) {
        for (int autre = 1; autre <= n; autre++) {
            if (autre != id) envoyer(autre, message);
        }
    }

    private void envoyer(int dest, Function<RestClient, RestClient.RequestHeadersSpec<?>> message) {
        files.computeIfAbsent(dest, d -> Executors.newSingleThreadExecutor())
                .execute(() -> transmettre(dest, message));
    }

    // Retransmission : on reessaie tant que le destinataire ne repond pas (delai, panne passagere)
    private void transmettre(int dest, Function<RestClient, RestClient.RequestHeadersSpec<?>> message) {
        while (!Thread.currentThread().isInterrupted()) {
            try {
                message.apply(client(dest)).retrieve().toBodilessEntity();
                return;
            } catch (Exception e) {
                autres.remove(dest);   // il a peut-etre redemarre a une autre adresse
                System.out.println("Philosophe " + id + " : philosophe " + dest + " injoignable, je retransmets...");
                try { Thread.sleep(500); } catch (InterruptedException ie) { return; }
            }
        }
    }

    // Adresse du philosophe "dest" : metadonnee philo-id de son instance dans Eureka
    private RestClient client(int dest) {
        if (!autres.containsKey(dest)) {
            for (ServiceInstance i : discoveryClient.getInstances("philosopher-service")) {
                String pid = i.getMetadata().get("philo-id");
                if (pid != null) autres.putIfAbsent(Integer.parseInt(pid), creerClient(i.getUri().toString()));
            }
        }
        RestClient c = autres.get(dest);
        if (c == null) throw new IllegalStateException("philosophe " + dest + " pas encore dans Eureka");
        return c;
    }

    // delais maximum : un philosophe lent ou muet ne bloque pas l'emetteur pour toujours
    private static RestClient creerClient(String url) {
        HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(1)).build();
        JdkClientHttpRequestFactory fabrique = new JdkClientHttpRequestFactory(http);
        fabrique.setReadTimeout(Duration.ofSeconds(2));
        return RestClient.builder().baseUrl(url).requestFactory(fabrique).build();
    }

    @PreDestroy
    public void arreter() { files.values().forEach(ExecutorService::shutdownNow); }
}
