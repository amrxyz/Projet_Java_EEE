package com.example.philosophe;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

// Partie 5 : le philosophe qui recoit la requete joue le role de Master.
//   GET /master/degres?noeuds=1000&aretes=100000&taches=5&workers=5
//   GET /master/accessible?noeuds=1000&aretes=2000&s=1&t=500
@RestController
public class Master {

    private final KafkaTemplate<String, Object> kafka;
    private final Map<String, Map<Integer, Graphe.Resultat>> recus = new ConcurrentHashMap<>();

    @Value("${philo.relance-ms:3000}") private long relance;   // au-dela, on relance les taches sans resultat
    // 30 relances = 90 s : plus long que les 45 s que Kafka attend avant de redonner la partition d'un Worker mort
    @Value("${philo.relances-max:30}") private int relancesMax = 30;

    public Master(KafkaTemplate<String, Object> kafka) {
        this.kafka = kafka;
    }

    // Chaque philosophe a son propre groupe : il recoit tous les resultats et garde ceux de SES calculs
    @KafkaListener(topics = "graphe-resultats", groupId = "master-${philo.id}",
            properties = "spring.json.value.default.type=com.example.philosophe.Graphe$Resultat")
    public void recevoir(Graphe.Resultat r) {
        Map<Integer, Graphe.Resultat> m = recus.get(r.calcul());
        if (m != null) m.putIfAbsent(r.numero(), r);   // un resultat en double (Worker en retard) est ignore
    }

    public List<Graphe.Resultat> executer(List<Graphe.Tache> taches) throws InterruptedException {
        return executer(taches, 5);
    }

    // Envoie les taches, attend tous les resultats, relance celles d'un Worker en panne ou trop lent
    public List<Graphe.Resultat> executer(List<Graphe.Tache> taches, int workers) throws InterruptedException {
        String calcul = taches.get(0).calcul();
        Map<Integer, Graphe.Resultat> m = new ConcurrentHashMap<>();
        recus.put(calcul, m);
        try {
            taches.forEach(t -> envoyer(t, workers));
            long debut = System.currentTimeMillis();
            int relances = 0;
            while (m.size() < taches.size()) {
                Thread.sleep(5);
                if (System.currentTimeMillis() - debut > relance) {
                    if (++relances > relancesMax) {
                        throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,
                                "Aucun Worker ne repond : " + m.size() + "/" + taches.size() + " resultats");
                    }
                    for (Graphe.Tache t : taches) {
                        if (!m.containsKey(t.numero())) {
                            System.out.println("Master : pas de resultat pour la tache " + t.numero() + ", je la relance");
                            envoyer(t, workers);
                        }
                    }
                    debut = System.currentTimeMillis();
                }
            }
            return new ArrayList<>(m.values());
        } finally {
            recus.remove(calcul);
        }
    }

    // Le topic a 5 partitions, une par Worker : n'utiliser que "workers" partitions = faire travailler "workers" Workers
    private void envoyer(Graphe.Tache t, int workers) {
        kafka.send("graphe-taches", t.numero() % workers, String.valueOf(t.numero()), t);
    }

    // Kafka refuse les messages de plus de 1 Mo : au plus 20 000 aretes par tache (aller ET retour)
    private static int nombreDeTaches(int demande, int aretes) {
        return Math.max(demande, (aretes + 19_999) / 20_000);
    }

    @GetMapping("/master/degres")
    public Map<String, Object> degres(@RequestParam int noeuds, @RequestParam int aretes,
                                      @RequestParam(defaultValue = "5") int taches,
                                      @RequestParam(defaultValue = "5") int workers) throws InterruptedException {
        verifier(noeuds, aretes, taches, workers);
        List<int[]> g = Graphe.aleatoire(noeuds, aretes);
        taches = nombreDeTaches(taches, aretes);
        String calcul = UUID.randomUUID().toString();
        List<Graphe.Tache> ts = new ArrayList<>();
        List<List<int[]>> parties = Graphe.decouper(g, taches);
        for (int i = 0; i < taches; i++) ts.add(new Graphe.Tache(calcul, i, "DEGRE", parties.get(i), Set.of()));

        long t0 = System.currentTimeMillis();
        Map<Integer, Integer> total = new HashMap<>();
        for (Graphe.Resultat r : executer(ts, workers)) r.degres().forEach((k, v) -> total.merge(k, v, Integer::sum));
        long distribue = System.currentTimeMillis() - t0;

        t0 = System.currentTimeMillis();
        Map<Integer, Integer> sequentiel = Graphe.degres(g);
        long seq = System.currentTimeMillis() - t0;

        return Map.of("taches", taches, "workers", workers, "tempsDistribueMs", distribue, "tempsSequentielMs", seq,
                "resultatIdentiqueAuSequentiel", total.equals(sequentiel),
                "sommeDesDegres", total.values().stream().mapToInt(Integer::intValue).sum());
    }

    // Parcours en largeur parallele : a chaque etape, chaque Worker donne les successeurs de la frontiere
    @GetMapping("/master/accessible")
    public Map<String, Object> accessible(@RequestParam int noeuds, @RequestParam int aretes,
                                          @RequestParam(defaultValue = "5") int taches,
                                          @RequestParam(defaultValue = "5") int workers,
                                          @RequestParam int s, @RequestParam int t) throws InterruptedException {
        verifier(noeuds, aretes, taches, workers);
        List<int[]> g = Graphe.aleatoire(noeuds, aretes);
        taches = nombreDeTaches(taches, aretes);
        List<List<int[]>> parties = Graphe.decouper(g, taches);
        List<Set<Integer>> sources = parties.stream().map(Graphe::sources).toList();
        Set<Integer> vus = new HashSet<>(Set.of(s));
        Set<Integer> frontiere = Set.of(s);
        int etapes = 0;
        long t0 = System.currentTimeMillis();
        while (!frontiere.isEmpty() && !vus.contains(t)) {
            String calcul = UUID.randomUUID().toString();
            List<Graphe.Tache> ts = new ArrayList<>();
            for (int i = 0; i < taches; i++) {
                Set<Integer> utile = new HashSet<>(frontiere);
                utile.retainAll(sources.get(i));   // seuls les noeuds qui ont un arc dans cette partie
                ts.add(new Graphe.Tache(calcul, i, "SUCCESSEURS", parties.get(i), utile));
            }
            Set<Integer> suivants = new HashSet<>();
            for (Graphe.Resultat r : executer(ts, workers)) suivants.addAll(r.successeurs());
            suivants.removeAll(vus);
            vus.addAll(suivants);
            frontiere = suivants;
            etapes++;
        }
        return Map.of("accessible", vus.contains(t), "etapes", etapes, "tempsMs", System.currentTimeMillis() - t0,
                "resultatSequentiel", Graphe.accessible(g, s, t));
    }

    private static void verifier(int noeuds, int aretes, int taches, int workers) {
        if (noeuds < 1 || aretes < 1 || taches < 1 || workers < 1 || workers > 5) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "noeuds, aretes, taches >= 1 et 1 <= workers <= 5");
        }
    }
}
