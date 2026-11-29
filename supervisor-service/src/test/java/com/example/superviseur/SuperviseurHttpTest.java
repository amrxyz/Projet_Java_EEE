package com.example.superviseur;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.web.client.RestClient;

// Faille 2 avec le vrai serveur web : chaque requete HTTP = un thread Tomcat (Eureka desactive)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"superviseur.delai-ms=50", "eureka.client.enabled=false"})
class SuperviseurHttpTest {

    @Value("${local.server.port}")
    private int port;

    @Test
    void plusieursRequetesSimultaneesObtiennentLaMemeFourchette() throws InterruptedException {
        RestClient client = RestClient.create("http://localhost:" + port);
        List<Integer> obtenue = new ArrayList<>();
        List<Thread> threads = new ArrayList<>();
        for (int id = 1; id <= 5; id++) {
            int p = id;
            threads.add(new Thread(() -> {
                if (Boolean.TRUE.equals(client.post().uri("/fourchettes/4/prendre/" + p).retrieve().body(Boolean.class)))
                    synchronized (obtenue) { obtenue.add(p); }
            }));
        }
        threads.forEach(Thread::start);
        for (Thread t : threads) t.join();
        assertTrue(obtenue.size() > 1, "F4 donnee a " + obtenue);
    }
}
