package com.example.philosophe;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import org.junit.jupiter.api.Test;

// Partie 3.3 : 5 philosophes qui s'echangent leurs messages en memoire (sans HTTP).
// Les jetons voyagent avec un delai aleatoire (reseau lent, messages qui se croisent).
class JetonsTest {

    private static final int N = 5;
    private final Jetons[] p = new Jetons[N + 1];
    private final int[] utilisePar = new int[N + 1];   // fourchette -> philosophe qui mange avec (0 = personne)
    private final List<String> violations = new ArrayList<>();

    private void reseau() {
        for (int i = 1; i <= N; i++) p[i] = new Jetons(i, N);
        for (int i = 1; i <= N; i++) {
            int moi = i;
            p[i].setReseau(new Jetons.Reseau() {
                public void diffuserDemande(Jetons.Demande d) { pourTous(j -> p[j].recevoirDemande(d)); }
                public void diffuserFin(int id) { pourTous(j -> p[j].recevoirFin(id)); }
                public void envoyerJeton(int dest, int f, long numero) {
                    new Thread(() -> { dormir(new Random().nextInt(5)); p[dest].recevoirJeton(f, numero); }).start();
                }
                private void pourTous(java.util.function.IntConsumer envoi) {
                    for (int j = 1; j <= N; j++) if (j != moi) envoi.accept(j);
                }
            });
        }
    }

    @Test
    void exclusionMutuellePasDInterblocageNiDeFamine() throws InterruptedException {
        reseau();
        int[] repas = new int[N + 1];
        List<Thread> philosophes = new ArrayList<>();
        for (int i = 1; i <= N; i++) {
            int id = i;
            philosophes.add(new Thread(() -> {
                for (int r = 0; r < 20; r++) {          // tous ont faim en meme temps, sans reflechir
                    p[id].demander();
                    while (!p[id].peutManger()) dormir(1);
                    manger(id);
                    repas[id]++;
                    p[id].liberer();
                }
            }));
        }
        philosophes.forEach(Thread::start);
        for (Thread t : philosophes) t.join(20000);

        assertTrue(violations.isEmpty(), "fourchette utilisee par deux philosophes : " + violations);
        for (int i = 1; i <= N; i++) assertEquals(20, repas[i], "philosophe " + i + " bloque ou affame");
    }

    @Test
    void retransmission_unJetonRecuDeuxFoisNeSeDedoublePas() throws InterruptedException {
        reseau();
        p[2].recevoirJeton(3, 5);                          // P2 recoit le jeton de F3 (passage n°5)
        p[2].recevoirDemande(new Jetons.Demande(3, 1));    // P3 a faim => P2 lui passe F3 (passage n°6)
        Thread.sleep(50);
        p[2].recevoirJeton(3, 5);                          // le passage n°5 arrive une 2e fois (retransmis)
        assertFalse(p[2].aLeJeton(3), "doublon accepte : F3 existerait en deux exemplaires");
        assertTrue(p[3].aLeJeton(3));
    }

    private void manger(int id) {
        int g = id, d = id % N + 1;
        synchronized (utilisePar) {
            if (utilisePar[g] != 0 || utilisePar[d] != 0) violations.add("P" + id);
            utilisePar[g] = id;
            utilisePar[d] = id;
        }
        dormir(2);
        synchronized (utilisePar) {
            utilisePar[g] = 0;
            utilisePar[d] = 0;
        }
    }

    private static void dormir(int ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}
