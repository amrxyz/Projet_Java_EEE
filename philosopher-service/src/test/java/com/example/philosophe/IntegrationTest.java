package com.example.philosophe;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;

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
// Eureka est remplace par la liste fixe du DiscoveryClient "simple".
class IntegrationTest {

    private static final int N = 5;

    // --- pannes injectees dans les messages recus ---
    static final Set<Integer> coupes = ConcurrentHashMap.newKeySet();   // philosophes injoignables
    static volatile double pertes;                                      // part des messages ou accuses perdus
    static volatile int delaiMaxMs;                                     // lenteur du reseau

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

    // Tous les philosophes demandent en meme temps, sans reflechir. Verifie l'exclusion mutuelle et la fin.
    private void repas(IntFunction<ProtocoleDistribue> protocole, int nombre) throws InterruptedException {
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
        philosophes.forEach(Thread::interrupt);
        assertTrue(violations.isEmpty(), "exclusion mutuelle violee : " + violations);
        assertEquals(N, termines.get(), "au moins un philosophe est bloque ou affame");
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
