package com.example.philosophe;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntFunction;

import org.apache.curator.test.TestingServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.web.filter.OncePerRequestFilter;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

// Tests d'integration : 5 vrais micro-services Spring Boot (Tomcat, HTTP) dans la JVM du test.
// Eureka est remplace par la liste fixe du DiscoveryClient "simple". ZooKeeper est embarque.
class IntegrationTest {

    private static final int N = 5;

    // --- pannes injectees dans les messages recus ---
    static final Set<Integer> coupes = ConcurrentHashMap.newKeySet();   // philosophes injoignables
    static volatile double pertes;                                      // part des messages ou accuses perdus
    static volatile int delaiMaxMs;                                     // lenteur du reseau
    static final AtomicLong messages = new AtomicLong();

    @SpringBootConfiguration
    @EnableAutoConfiguration
    @Import(JetonController.class)
    static class Noeud {
        @Bean
        Jetons jetons(@Value("${philo.id}") int id) { return new Jetons(id, N); }

        @Bean
        OncePerRequestFilter pannes(@Value("${philo.id}") int id) {
            return new OncePerRequestFilter() {
                @Override
                protected void doFilterInternal(HttpServletRequest requete, HttpServletResponse reponse, FilterChain suite)
                        throws ServletException, IOException {
                    messages.incrementAndGet();
                    if (coupes.contains(id)) { reponse.sendError(503); return; }
                    dormir(ThreadLocalRandom.current().nextInt(delaiMaxMs + 1));
                    if (ThreadLocalRandom.current().nextDouble() < pertes) { reponse.sendError(503); return; }   // message perdu
                    suite.doFilter(requete, reponse);
                    if (ThreadLocalRandom.current().nextDouble() < pertes) reponse.setStatus(503);   // accuse perdu => doublon
                }
            };
        }
    }

    private static final List<ConfigurableApplicationContext> services = new ArrayList<>();

    @BeforeAll   // une seule fois : demarrer 5 services Spring prend plusieurs secondes
    static void demarrer() throws IOException {
        int[] ports = new int[N + 1];
        for (int i = 1; i <= N; i++) {
            try (ServerSocket s = new ServerSocket(0)) { ports[i] = s.getLocalPort(); }
        }
        for (int i = 1; i <= N; i++) {
            List<String> args = new ArrayList<>(List.of("--server.port=" + ports[i], "--philo.id=" + i,
                    "--philo.nombre=" + N, "--eureka.client.enabled=false",
                    "--spring.kafka.admin.auto-create=false", "--server.shutdown=immediate"));   // pas de Kafka ici
            for (int j = 1; j <= N; j++) {
                String instance = "--spring.cloud.discovery.client.simple.instances.philosopher-service[" + (j - 1) + "].";
                args.add(instance + "uri=http://localhost:" + ports[j]);
                args.add(instance + "metadata.philo-id=" + j);
            }
            services.add(new SpringApplicationBuilder(Noeud.class).run(args.toArray(String[]::new)));
        }
    }

    @AfterAll
    static void arreter() { services.forEach(ConfigurableApplicationContext::close); }

    @BeforeEach
    void reseauSain() {
        coupes.clear();
        pertes = 0;
        delaiMaxMs = 0;
    }

    private Jetons jetons(int id) { return services.get(id - 1).getBean(Jetons.class); }

    @Test
    void diffusionEtTransfertDesJetonsParHttp() {
        jetons(1).demander(2, 4);                       // jetons detenus au depart par P2 et P4
        attendre(() -> jetons(1).peutManger(), 10_000);
        assertFalse(jetons(2).aLeJeton(2));
        assertFalse(jetons(4).aLeJeton(4));
        jetons(1).liberer();
    }

    @Test
    void concurrence_jamaisUneFourchettePourDeuxPhilosophes() throws Exception {
        repas(this::jetons, 30);
    }

    @Test
    void resilience_delaisMessagesPerdusEtDoublons() throws Exception {
        delaiMaxMs = 20;
        pertes = 0.15;
        repas(this::jetons, 5);
    }

    @Test
    void resilience_philosopheInjoignablePuisDeRetour() {
        coupes.add(3);                                  // P3 ne recoit plus rien
        jetons(1).demander(1, 3);                       // il faut le jeton 3, detenu par P3
        dormir(1500);
        assertFalse(jetons(1).peutManger(), "impossible de manger sans le jeton de P3");
        coupes.clear();                                 // fin de la coupure : la demande est retransmise
        attendre(() -> jetons(1).peutManger(), 10_000);
        jetons(1).liberer();
    }

    @Test
    void resilience_zooKeeperLibereLesVerrousDUnPhilosopheDisparu() throws Exception {
        try (TestingServer serveur = new TestingServer();
             VerrousZooKeeper survivant = new VerrousZooKeeper(serveur.getConnectString(), 2)) {
            // avec 2 fourchettes, les deux philosophes ont forcement besoin des memes
            VerrousZooKeeper disparu = new VerrousZooKeeper(serveur.getConnectString(), 2);
            disparu.prendre();
            disparu.close();                            // il part SANS liberer : ZooKeeper supprime ses verrous
            assertTimeoutPreemptively(Duration.ofSeconds(10), () -> {
                survivant.prendre();
                survivant.liberer();
            });
        }
    }

    // Partie 3.4 : meme charge pour les deux solutions, resultats ecrits dans target/comparaison.md
    @Test
    void comparaison_jetonsContreZooKeeper() throws Exception {
        int repasParPhilosophe = 30;
        messages.set(0);
        long jetonsMs = repas(this::jetons, repasParPhilosophe);
        long jetonsMessages = messages.get();

        long zkMs;
        try (TestingServer serveur = new TestingServer()) {
            VerrousZooKeeper[] clients = new VerrousZooKeeper[N + 1];
            for (int i = 1; i <= N; i++) clients[i] = new VerrousZooKeeper(serveur.getConnectString(), N);
            zkMs = repas(i -> clients[i], repasParPhilosophe);

            for (int i = 1; i <= N; i++) clients[i].close();
        }

        int total = N * repasParPhilosophe;
        Files.writeString(Path.of("target", "comparaison.md"), """
                | Solution (%d philosophes, %d repas) | Duree totale | Messages HTTP par repas |
                |---|---|---|
                | Jetons (HTTP) | %d ms | %.1f |
                | ZooKeeper (embarque) | %d ms | 0 (requetes au serveur ZooKeeper) |
                """.formatted(N, total, jetonsMs, (double) jetonsMessages / total, zkMs));
    }

    // Tous les philosophes demandent en meme temps, sans reflechir. Verifie l'exclusion mutuelle et la fin.
    private long repas(IntFunction<ProtocoleDistribue> protocole, int nombre) throws InterruptedException {
        AtomicInteger[] utilisee = new AtomicInteger[N + 1];
        for (int f = 1; f <= N; f++) utilisee[f] = new AtomicInteger();
        List<String> violations = new ArrayList<>();
        AtomicInteger termines = new AtomicInteger();
        List<Thread> philosophes = new ArrayList<>();
        for (int i = 1; i <= N; i++) {
            ProtocoleDistribue p = protocole.apply(i);
            philosophes.add(new Thread(() -> {
                try {
                    for (int r = 0; r < nombre; r++) {
                        int[] f = p.prendre();
                        for (int x : f) if (utilisee[x].incrementAndGet() > 1) violations.add("fourchette " + x);
                        dormir(2);
                        for (int x : f) utilisee[x].decrementAndGet();
                        p.liberer();
                    }
                    termines.incrementAndGet();
                } catch (Exception e) {
                    violations.add(e.toString());
                }
            }));
        }
        long debut = System.currentTimeMillis();
        philosophes.forEach(Thread::start);
        for (Thread t : philosophes) t.join(Math.max(1, debut + 60_000 - System.currentTimeMillis()));
        long duree = System.currentTimeMillis() - debut;
        philosophes.forEach(Thread::interrupt);
        assertTrue(violations.isEmpty(), "exclusion mutuelle violee : " + violations);
        assertEquals(N, termines.get(), "au moins un philosophe est bloque ou affame");
        return duree;
    }

    private static void attendre(java.util.function.BooleanSupplier condition, long maxMs) {
        long fin = System.currentTimeMillis() + maxMs;
        while (!condition.getAsBoolean()) {
            assertTrue(System.currentTimeMillis() < fin, "condition jamais vraie");
            dormir(20);
        }
    }

    private static void dormir(int ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}
