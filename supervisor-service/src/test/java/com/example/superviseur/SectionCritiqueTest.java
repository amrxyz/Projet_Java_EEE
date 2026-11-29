package com.example.superviseur;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;

// Partie 3.1 / 3.2 : un philosophe demande ses deux fourchettes en une seule requete.
class SectionCritiqueTest {

    // P1 (F1, F2) et P2 (F2, F3) demandent en meme temps : ils partagent F2
    private List<Integer> voisinsEnMemeTemps(SectionCritiqueController s, boolean verrou) throws InterruptedException {
        List<Integer> servis = new ArrayList<>();
        List<Thread> threads = new ArrayList<>();
        for (int id = 1; id <= 2; id++) {
            int p = id;
            threads.add(new Thread(() -> {
                try {
                    boolean ok = verrou ? s.avecVerrou(p) : s.sansVerrou(p);
                    if (ok) synchronized (servis) { servis.add(p); }
                } catch (InterruptedException ignored) { }
            }));
        }
        threads.forEach(Thread::start);
        for (Thread t : threads) t.join();
        return servis;
    }

    @RepeatedTest(3)
    void partie31_sansVerrou_deuxVoisinsMangentAvecLaMemeFourchette() throws InterruptedException {
        assertEquals(2, voisinsEnMemeTemps(new SectionCritiqueController(5, 30), false).size());   // F2 donnee deux fois
    }

    @RepeatedTest(3)
    void partie32_avecVerrou_unSeulDesDeuxVoisins() throws InterruptedException {
        assertEquals(1, voisinsEnMemeTemps(new SectionCritiqueController(5, 30), true).size());
    }

    @Test
    void partie32_pasDInterblocage_lesDeuxOuAucune() {
        // Les 5 ont faim en meme temps (le cas qui bloquait en partie 2) : chacun finit par manger
        SectionCritiqueController s = new SectionCritiqueController(5, 0);
        for (int tour = 0; tour < 5; tour++) {
            for (int id = 1; id <= 5; id++) {
                if (!s.ordre().contains(id) && s.avecVerrou(id)) s.rendre(id);   // mange puis rend les deux
            }
        }
        assertEquals(5, s.ordre().size());
    }

    @Test
    void partie32_pasDeFamine_unVoisinArriveAvantPasseAvant() {
        SectionCritiqueController s = new SectionCritiqueController(5, 0);
        assertTrue(s.avecVerrou(1));     // P1 mange (F1, F2)
        assertFalse(s.avecVerrou(2));    // P2 attend F2 -> il entre dans la file
        s.rendre(1);
        assertFalse(s.avecVerrou(1));    // P1 a de nouveau faim : P2, son voisin, est arrive avant lui
        assertTrue(s.avecVerrou(2));
        assertEquals(List.of(1, 2), s.ordre());
    }
}
