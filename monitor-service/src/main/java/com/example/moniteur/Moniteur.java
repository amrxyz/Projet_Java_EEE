package com.example.moniteur;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

// Consomme les evenements Kafka et reconstruit l'historique de chaque philosophe grace a son horloge.
// synchronized : le listener Kafka et les requetes REST ne doivent pas travailler en meme temps.
@Component
public class Moniteur {

    public record EtatPhilosophe(int id, String etat, int repas, List<Integer> fourchettes, long horloge, int trous) {}

    public record TableauDeBord(List<EtatPhilosophe> philosophes, int mangentMaintenant, int maxMangentEnMemeTemps,
                                boolean interblocage, List<Integer> conflits, List<Evenement> derniers) {}

    private final Map<Integer, List<Evenement>> historiques = new TreeMap<>();
    private final List<Evenement> derniers = new ArrayList<>();
    private final java.util.Set<Integer> totalConflits = new java.util.TreeSet<>();   // fourchettes deja en conflit
    private int maxMangent = 0;
    private long dernierRecu = 0;

    // Un groupe neuf a chaque demarrage : un arret brutal laisse sinon l'ancien membre dans le groupe monitor-group,
    // et Kafka attend environ 13 s la fin de sa session avant de nous donner la partition (demarrage tres lent).
    @KafkaListener(topics = "philosophes-evenements", groupId = "monitor-#{T(System).currentTimeMillis()}")
    public synchronized void recevoir(Evenement e) {
        historiques.computeIfAbsent(e.philosophe(), k -> new ArrayList<>()).add(e);
        derniers.add(e);
        if (derniers.size() > 30) derniers.remove(0);
        dernierRecu = System.currentTimeMillis();
        maxMangent = Math.max(maxMangent, tableauDeBord().mangentMaintenant());
        System.out.println("Moniteur : philosophe " + e.philosophe() + " " + e.type() + " (horloge " + e.horloge() + ")");
    }

    public synchronized List<Evenement> historique(int id) {
        List<Evenement> h = new ArrayList<>(historiques.getOrDefault(id, List.of()));
        h.sort(Comparator.comparingLong(Evenement::horloge));
        return h;
    }

    // On rejoue l'historique dans l'ordre de l'horloge ; un saut d'horloge = evenement manquant
    public synchronized EtatPhilosophe etatPhilosophe(int id) {
        String etat = "PENSE";
        int repas = 0, trous = 0;
        long derniere = 0;
        List<Integer> fourchettes = new ArrayList<>();
        for (Evenement e : historique(id)) {
            if (derniere != 0 && e.horloge() != derniere + 1) trous++;
            derniere = e.horloge();
            switch (e.type()) {
                case "HUNGRY" -> etat = "A_FAIM";
                case "EATING" -> { etat = "MANGE"; repas++; }
                case "DONE" -> etat = "PENSE";
                case "PREND_FOURCHETTE" -> fourchettes.add(e.fourchette());
                case "REND_FOURCHETTE" -> fourchettes.remove(Integer.valueOf(e.fourchette()));
                default -> { }
            }
        }
        return new EtatPhilosophe(id, etat, repas, fourchettes, derniere, trous);
    }

    // Interblocage suspecte : tous ont faim, chacun tient une fourchette, rien ne bouge depuis 3 s
    public synchronized TableauDeBord tableauDeBord() {
        List<EtatPhilosophe> philosophes = new ArrayList<>();
        historiques.keySet().forEach(id -> philosophes.add(etatPhilosophe(id)));
        int mangent = (int) philosophes.stream().filter(p -> p.etat().equals("MANGE")).count();
        boolean bloque = !philosophes.isEmpty()
                && philosophes.stream().allMatch(p -> p.etat().equals("A_FAIM") && !p.fourchettes().isEmpty())
                && System.currentTimeMillis() - dernierRecu > 3000;
        // Conflit = une meme fourchette tenue par deux philosophes (exclusion mutuelle violee, partie 3.1)
        List<Integer> tenues = new ArrayList<>(), conflits = new ArrayList<>();
        philosophes.forEach(p -> p.fourchettes().forEach(f -> { if (tenues.contains(f)) conflits.add(f); tenues.add(f); }));
        if (!conflits.isEmpty()) totalConflits.addAll(conflits);
        return new TableauDeBord(philosophes, mangent, maxMangent, bloque, new ArrayList<>(totalConflits), new ArrayList<>(derniers));
    }

    public synchronized void vider() {
        historiques.clear();
        derniers.clear();
        totalConflits.clear();
        maxMangent = 0;
    }
}
