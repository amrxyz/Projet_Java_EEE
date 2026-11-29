package com.example.superviseur;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

// Partie 3 : le philosophe demande ses DEUX fourchettes en une seule requete.
// Philosophe i : fourchettes i et i % n + 1.
@RestController
public class SectionCritiqueController {

    private final int n;
    private final long delai;
    private final boolean[] libre;
    private final List<Integer> file = new ArrayList<>();          // ordre d'arrivee (anti-famine)
    private final List<Integer> ordreServis = new ArrayList<>();

    public SectionCritiqueController(@Value("${superviseur.fourchettes}") int n, @Value("${superviseur.delai-ms}") long delai) {
        this.n = n;
        this.delai = delai;
        libre = new boolean[n + 1];
        Arrays.fill(libre, true);
    }

    // 3.1 SANS verrou : "verifier les deux puis reserver les deux" n'est pas atomique.
    // Deux voisins traites en meme temps par deux threads Tomcat peuvent obtenir la fourchette commune.
    @PostMapping("/deux/{id}/sans-verrou")
    public boolean sansVerrou(@PathVariable int id) throws InterruptedException {
        int g = id, d = id % n + 1;
        if (!libre[g] || !libre[d]) return false;
        Thread.sleep(delai);
        libre[g] = false;
        libre[d] = false;
        servi(id);
        return true;
    }

    // 3.2 AVEC verrou (section critique) : synchronized => un seul thread a la fois.
    // Les DEUX ou AUCUNE => pas d'interblocage. File d'arrivee => un voisin arrive avant passe avant (pas de famine).
    @PostMapping("/deux/{id}/avec-verrou")
    public synchronized boolean avecVerrou(@PathVariable int id) {
        if (!file.contains(id)) file.add(id);
        for (int autre : file) {
            if (autre == id) break;
            if (autre % n + 1 == id || id % n + 1 == autre) return false;   // voisin arrive avant moi
        }
        int g = id, d = id % n + 1;
        if (!libre[g] || !libre[d]) return false;
        libre[g] = false;
        libre[d] = false;
        file.remove(Integer.valueOf(id));
        servi(id);
        return true;
    }

    @PostMapping("/deux/{id}/rendre")
    public synchronized void rendre(@PathVariable int id) {
        libre[id] = true;
        libre[id % n + 1] = true;
    }

    // Ordre dans lequel les philosophes ont ete servis (comme au TP2)
    @GetMapping("/deux/ordre")
    public synchronized List<Integer> ordre() {
        return new ArrayList<>(ordreServis);
    }

    private synchronized void servi(int id) {
        ordreServis.add(id);
        System.out.println("Superviseur : philosophe " + id + " prend les fourchettes " + id + " et " + (id % n + 1));
    }
}
