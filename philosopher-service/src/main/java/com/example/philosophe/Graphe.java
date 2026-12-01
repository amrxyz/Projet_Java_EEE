package com.example.philosophe;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

// Partie 5 : calculs sur un graphe donne par sa liste d'aretes {u, v}.
public class Graphe {

    // Message Kafka Master -> Worker.  type = DEGRE ou SUCCESSEURS
    public record Tache(String calcul, int numero, String type, List<int[]> aretes, Set<Integer> frontiere) {}

    // Message Kafka Worker -> Master
    public record Resultat(String calcul, int numero, Map<Integer, Integer> degres, Set<Integer> successeurs) {}

    public static List<int[]> aleatoire(int noeuds, int aretes) {
        Random r = new Random(42);   // meme graphe a chaque fois (comparaisons reproductibles)
        List<int[]> g = new ArrayList<>();
        for (int i = 0; i < aretes; i++) g.add(new int[] {r.nextInt(noeuds), r.nextInt(noeuds)});
        return g;
    }

    // Partitionnement par ARETES : chaque arete va dans exactement une partie (arete i -> partie i % k).
    // Une arete entre deux "zones" du graphe n'est donc jamais comptee deux fois.
    public static List<List<int[]>> decouper(List<int[]> aretes, int k) {
        List<List<int[]>> parties = new ArrayList<>();
        for (int i = 0; i < k; i++) parties.add(new ArrayList<>());
        for (int i = 0; i < aretes.size(); i++) parties.get(i % k).add(aretes.get(i));
        return parties;
    }

    // Degre (graphe non oriente) : chaque arete {u, v} ajoute 1 a u et 1 a v
    public static Map<Integer, Integer> degres(List<int[]> aretes) {
        Map<Integer, Integer> d = new HashMap<>();
        for (int[] a : aretes) {
            d.merge(a[0], 1, Integer::sum);
            d.merge(a[1], 1, Integer::sum);
        }
        return d;
    }

    // Accessibilite (graphe oriente) : successeurs des noeuds de la frontiere, dans cette partie des aretes
    public static Set<Integer> successeurs(List<int[]> aretes, Set<Integer> frontiere) {
        Set<Integer> s = new HashSet<>();
        for (int[] a : aretes) if (frontiere.contains(a[0])) s.add(a[1]);
        return s;
    }

    // noeuds qui sont le depart d'au moins un arc
    public static Set<Integer> sources(List<int[]> aretes) {
        Set<Integer> s = new HashSet<>();
        for (int[] a : aretes) s.add(a[0]);
        return s;
    }

    // Version sequentielle (parcours en largeur) pour verifier le resultat distribue
    public static boolean accessible(List<int[]> aretes, int s, int t) {
        Map<Integer, List<Integer>> voisins = new HashMap<>();
        for (int[] a : aretes) voisins.computeIfAbsent(a[0], k -> new ArrayList<>()).add(a[1]);
        Set<Integer> vus = new HashSet<>(Set.of(s));
        ArrayDeque<Integer> file = new ArrayDeque<>(vus);
        while (!file.isEmpty()) {
            for (int v : voisins.getOrDefault(file.poll(), List.of())) if (vus.add(v)) file.add(v);
        }
        return vus.contains(t);
    }
}
