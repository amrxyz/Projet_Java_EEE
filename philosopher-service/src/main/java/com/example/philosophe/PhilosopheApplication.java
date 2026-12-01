package com.example.philosophe;

import java.util.List;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.discovery.DiscoveryClient;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;

// Une instance = un philosophe. N instances du meme service sur des ports differents (TP1) :
//   java -jar philosopher-service.jar --server.port=9001 --philo.id=1
@SpringBootApplication
public class PhilosopheApplication implements CommandLineRunner {

    @Value("${philo.id}") private int id;
    @Value("${philo.nombre}") private int n;
    @Value("${philo.mode}") private String mode;   // GATE, SUPERVISE, SANS_VERROU, AVEC_VERROU, JETONS, ZOOKEEPER
    @Value("${philo.zookeeper}") private String zookeeper;
    @Value("${philo.penser-max-ms}") private int penserMax;
    @Value("${philo.manger-max-ms}") private int mangerMax;
    @Value("${philo.pause-entre-fourchettes-ms}") private int pause;

    private final KafkaTemplate<String, Object> kafka;
    private final DiscoveryClient discoveryClient;
    private final Jetons jetons;

    public PhilosopheApplication(KafkaTemplate<String, Object> kafka, DiscoveryClient discoveryClient, Jetons jetons) {
        this.kafka = kafka;
        this.discoveryClient = discoveryClient;
        this.jetons = jetons;
    }

    public static void main(String[] args) {
        SpringApplication.run(PhilosopheApplication.class, args);
    }

    @Bean
    static Jetons jetons(@Value("${philo.id}") int id, @Value("${philo.nombre}") int n) {
        return new Jetons(id, n);
    }

    // Partie 5 : topic des taches avec 5 partitions pour que les Workers du meme groupe se les partagent
    @Bean
    static NewTopic grapheTaches() {
        return TopicBuilder.name("graphe-taches").partitions(5).build();
    }

    // La boucle infinie tourne dans son propre fil : run() rend la main, sinon Spring ne declare jamais
    // le service "pret" (GET /actuator/health resterait OUT_OF_SERVICE)
    @Override
    public void run(String... args) {
        new Thread(() -> {
            try {
                vivre();
            } catch (Throwable e) {
                // panne fatale : on arrete le service pour que Docker / Kubernetes le relance
                e.printStackTrace();
                System.exit(1);
            }
        }, "philosophe").start();
    }

    private void vivre() throws InterruptedException {
        ClientSuperviseur superviseur = null;
        if (mode.equals("SUPERVISE") || mode.endsWith("VERROU")) {
            // l'adresse du superviseur est demandee a Eureka (TP Eureka)
            List<ServiceInstance> instances = discoveryClient.getInstances("supervisor-service");
            while (instances.isEmpty()) {
                System.out.println("Philosophe " + id + " : superviseur pas encore dans Eureka, j'attends...");
                Thread.sleep(2000);
                instances = discoveryClient.getInstances("supervisor-service");
            }
            superviseur = new ClientSuperviseur(instances.get(0).getUri().toString());
        }
        ProtocoleDistribue protocole = mode.equals("ZOOKEEPER") ? new VerrousZooKeeper(zookeeper, n) : jetons;
        System.out.println("Philosophe " + id + " demarre (mode " + mode + ")");
        new Philosophe(id, n, mode, kafka, superviseur, protocole, penserMax, mangerMax, pause).boucle();
    }
}
