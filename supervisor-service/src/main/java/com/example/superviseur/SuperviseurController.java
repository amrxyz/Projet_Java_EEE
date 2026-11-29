package com.example.superviseur;

import java.util.ArrayList;
import java.util.List;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

// Partie 2 : superviseur NAIF. Il donne une fourchette libre et accepte qu'on la rende, c'est tout.
// VOLONTAIREMENT : pas de synchronized (Tomcat = un thread par requete => course possible)
// et aucun controle (qui rend ? a-t-il le droit ? combien en a-t-il ?). Failles : voir les tests.
@RestController
public class SuperviseurController {

    public record Etat(int fourchette, boolean libre, int detenteur) {}

    private final int n;
    private final long delai;          // pause entre "verifier" et "reserver" pour rendre la course visible
    private final boolean[] libre;     // libre[1..n]
    private final int[] detenteur;     // 0 = personne

    public SuperviseurController(@Value("${superviseur.fourchettes}") int n, @Value("${superviseur.delai-ms}") long delai) {
        this.n = n;
        this.delai = delai;
        libre = new boolean[n + 1];
        detenteur = new int[n + 1];
        java.util.Arrays.fill(libre, true);
    }

    @GetMapping("/fourchettes")
    public List<Etat> toutes() {
        List<Etat> liste = new ArrayList<>();
        for (int f = 1; f <= n; f++) liste.add(new Etat(f, libre[f], detenteur[f]));
        return liste;
    }

    @GetMapping("/fourchettes/{f}")
    public boolean estLibre(@PathVariable int f) {
        verifier(f);
        return libre[f];
    }

    @PostMapping("/fourchettes/{f}/prendre/{id}")
    public boolean prendre(@PathVariable int f, @PathVariable int id) throws InterruptedException {
        verifier(f);
        if (!libre[f]) return false;
        Thread.sleep(delai);           // un autre thread peut verifier en meme temps ici
        libre[f] = false;
        detenteur[f] = id;
        System.out.println("Superviseur : fourchette " + f + " donnee au philosophe " + id);
        return true;
    }

    @PostMapping("/fourchettes/{f}/rendre/{id}")
    public void rendre(@PathVariable int f, @PathVariable int id) {
        verifier(f);
        libre[f] = true;               // FAILLE : on ne verifie pas que id est le detenteur
        detenteur[f] = 0;
        System.out.println("Superviseur : fourchette " + f + " rendue par le philosophe " + id);
    }

    private void verifier(int f) {
        if (f < 1 || f > n) throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Fourchette inconnue : " + f);
    }
}
