package com.example.philosophe;

import java.util.HashMap;
import java.util.Map;
import java.util.function.Function;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.discovery.DiscoveryClient;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestClient;

// Partie 3.3 : les philosophes se parlent directement en REST (version distribuee du TP2).
// Les adresses des autres philosophes sont trouvees dans Eureka (TP Eureka).
@RestController
public class JetonController implements Jetons.Reseau {

    private final Jetons jetons;
    private final DiscoveryClient discoveryClient;
    private final int id, n;
    private final Map<Integer, RestClient> autres = new HashMap<>();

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

    @PostMapping("/jetons/fin/{autre}")
    public void fin(@PathVariable int autre) { jetons.recevoirFin(autre); }

    @PostMapping("/jetons/jeton/{f}/{numero}")
    public void jeton(@PathVariable int f, @PathVariable long numero) {
        System.out.println("Philosophe " + id + " recoit le jeton de la fourchette " + f);
        jetons.recevoirJeton(f, numero);
    }

    // --- messages envoyes ---
    public void diffuserDemande(Jetons.Demande d) { pourTous(c -> c.post().uri("/jetons/demande").body(d)); }

    public void diffuserFin(int moi) { pourTous(c -> c.post().uri("/jetons/fin/" + moi)); }

    public void envoyerJeton(int dest, int f, long numero) {
        envoyer(dest, c -> c.post().uri("/jetons/jeton/" + f + "/" + numero));
    }

    private void pourTous(Function<RestClient, RestClient.RequestBodySpec> message) {
        for (int autre = 1; autre <= n; autre++) {
            if (autre != id) envoyer(autre, message);
        }
    }

    // Retransmission : on reessaie tant que le destinataire ne repond pas (delai, panne passagere)
    private void envoyer(int dest, Function<RestClient, RestClient.RequestBodySpec> message) {
        while (true) {
            try {
                message.apply(client(dest)).retrieve().toBodilessEntity();
                return;
            } catch (Exception e) {
                System.out.println("Philosophe " + id + " : philosophe " + dest + " injoignable, je retransmets...");
                try { Thread.sleep(500); } catch (InterruptedException ie) { Thread.currentThread().interrupt(); return; }
            }
        }
    }

    // Adresse du philosophe "dest" : metadonnee philo-id de son instance dans Eureka
    private synchronized RestClient client(int dest) {
        while (!autres.containsKey(dest)) {
            for (ServiceInstance i : discoveryClient.getInstances("philosopher-service")) {
                String pid = i.getMetadata().get("philo-id");
                if (pid != null) autres.putIfAbsent(Integer.parseInt(pid), RestClient.create(i.getUri().toString()));
            }
            if (!autres.containsKey(dest)) {
                System.out.println("Philosophe " + id + " : philosophe " + dest + " pas encore dans Eureka...");
                try { Thread.sleep(2000); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            }
        }
        return autres.get(dest);
    }
}
