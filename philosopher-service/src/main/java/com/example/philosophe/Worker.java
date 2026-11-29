package com.example.philosophe;

import java.util.Map;
import java.util.Set;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

// Partie 5 : chaque philosophe est aussi un Worker.
// Tous les Workers sont dans le MEME groupe "workers" : Kafka partage les taches entre eux (TP Kafka 1.8).
@Component
public class Worker {

    private final KafkaTemplate<String, Object> kafka;

    @Value("${philo.id}") private int id;
    @Value("${philo.worker-retard-ms:0}") private int retard;   // pour simuler un Worker lent

    public Worker(KafkaTemplate<String, Object> kafka) {
        this.kafka = kafka;
    }

    @KafkaListener(topics = "graphe-taches", groupId = "workers",
            properties = "spring.json.value.default.type=com.example.philosophe.Graphe$Tache")
    public void traiter(Graphe.Tache t) throws InterruptedException {
        System.out.println("Worker " + id + " : tache " + t.numero() + " (" + t.type() + ", " + t.aretes().size() + " aretes)");
        Thread.sleep(retard);
        Graphe.Resultat r = t.type().equals("DEGRE")
                ? new Graphe.Resultat(t.calcul(), t.numero(), Graphe.degres(t.aretes()), Set.of())
                : new Graphe.Resultat(t.calcul(), t.numero(), Map.of(), Graphe.successeurs(t.aretes(), t.frontiere()));
        kafka.send("graphe-resultats", r);
    }
}
