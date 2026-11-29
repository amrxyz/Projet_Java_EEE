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
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

// Partie 5 : le philosophe qui recoit la requete joue le role de Master.
//   GET /master/degres?noeuds=1000&aretes=100000&taches=5
//   GET /master/accessible?noeuds=1000&aretes=2000&taches=5&s=1&t=500
@RestController
public class Master {

    private final KafkaTemplate<String, Object> kafka;
    private final Map<String, Map<Integer, Graphe.Resultat>> recus = new ConcurrentHashMap<>();

    @Value("${philo.relance-ms:3000}") private long relance;   // au-dela, on relance les taches sans resultat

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

    // Envoie les taches, attend tous les resultats, relance celles d'un Worker en panne ou trop lent
    public List<Graphe.Resultat> executer(List<Graphe.Tache> taches) throws InterruptedException {
        Map<Integer, Graphe.Resultat> m = new ConcurrentHashMap<>();
        recus.put(taches.get(0).calcul(), m);
        taches.forEach(this::envoyer);
        long debut = System.currentTimeMillis();
        while (m.size() < taches.size()) {
            Thread.sleep(20);
            if (System.currentTimeMillis() - debut > relance) {
                for (Graphe.Tache t : taches) {
                    if (!m.containsKey(t.numero())) {
                        System.out.println("Master : pas de resultat pour la tache " + t.numero() + ", je la relance");
                        envoyer(t);
                    }
                }
                debut = System.currentTimeMillis();
            }
        }
        recus.remove(taches.get(0).calcul());
        return new ArrayList<>(m.values());
    }

    // Tache n -> partition n % 5 : chaque Worker du groupe (une partition chacun) recoit sa part
    private void envoyer(Graphe.Tache t) {
        kafka.send("graphe-taches", t.numero() % 5, String.valueOf(t.numero()), t);
    }

    // Kafka refuse les messages de plus de 1 Mo : au plus 40 000 aretes par tache
    private static int nombreDeTaches(int demande, int aretes) {
        return Math.max(demande, (aretes + 39_999) / 40_000);
    }

    @GetMapping("/master/degres")
    public Map<String, Object> degres(@RequestParam int noeuds, @RequestParam int aretes,
                                      @RequestParam(defaultValue = "5") int taches) throws InterruptedException {
        List<int[]> g = Graphe.aleatoire(noeuds, aretes);
        taches = nombreDeTaches(taches, aretes);
        String calcul = UUID.randomUUID().toString();
        List<Graphe.Tache> ts = new ArrayList<>();
        List<List<int[]>> parties = Graphe.decouper(g, taches);
        for (int i = 0; i < taches; i++) ts.add(new Graphe.Tache(calcul, i, "DEGRE", parties.get(i), Set.of()));

        long t0 = System.currentTimeMillis();
        Map<Integer, Integer> total = new HashMap<>();
        for (Graphe.Resultat r : executer(ts)) r.degres().forEach((k, v) -> total.merge(k, v, Integer::sum));
        long distribue = System.currentTimeMillis() - t0;

        t0 = System.currentTimeMillis();
        Map<Integer, Integer> sequentiel = Graphe.degres(g);
        long seq = System.currentTimeMillis() - t0;

        return Map.of("taches", taches, "tempsDistribueMs", distribue, "tempsSequentielMs", seq,
                "resultatIdentiqueAuSequentiel", total.equals(sequentiel),
                "sommeDesDegres", total.values().stream().mapToInt(Integer::intValue).sum());
    }

    // Parcours en largeur parallele : a chaque etape, chaque Worker donne les successeurs de la frontiere
    @GetMapping("/master/accessible")
    public Map<String, Object> accessible(@RequestParam int noeuds, @RequestParam int aretes,
                                          @RequestParam(defaultValue = "5") int taches,
                                          @RequestParam int s, @RequestParam int t) throws InterruptedException {
        List<int[]> g = Graphe.aleatoire(noeuds, aretes);
        taches = nombreDeTaches(taches, aretes);
        List<List<int[]>> parties = Graphe.decouper(g, taches);
        Set<Integer> vus = new HashSet<>(Set.of(s));
        Set<Integer> frontiere = Set.of(s);
        int etapes = 0;
        long t0 = System.currentTimeMillis();
        while (!frontiere.isEmpty() && !vus.contains(t)) {
            String calcul = UUID.randomUUID().toString();
            List<Graphe.Tache> ts = new ArrayList<>();
            for (int i = 0; i < taches; i++) ts.add(new Graphe.Tache(calcul, i, "SUCCESSEURS", parties.get(i), frontiere));
            Set<Integer> suivants = new HashSet<>();
            for (Graphe.Resultat r : executer(ts)) suivants.addAll(r.successeurs());
            suivants.removeAll(vus);
            vus.addAll(suivants);
            frontiere = suivants;
            etapes++;
        }
        return Map.of("accessible", vus.contains(t), "etapes", etapes, "tempsMs", System.currentTimeMillis() - t0,
                "resultatSequentiel", Graphe.accessible(g, s, t));
    }
}
