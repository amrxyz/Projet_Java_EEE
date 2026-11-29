package com.example.superviseur;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;

// Failles du superviseur naif (partie 2). Chaque test passe quand la faille est observee.
// Philosophe i : fourchettes i (gauche) et i % 5 + 1 (droite).
class SuperviseurControllerTest {

    private final SuperviseurController s = new SuperviseurController(5, 0);

    @Test
    @DisplayName("Cas normal : prendre une fourchette libre puis la rendre")
    void casNormal() throws Exception {
        assertTrue(s.prendre(1, 1));
        assertFalse(s.prendre(1, 5));
        s.rendre(1, 1);
        assertTrue(s.estLibre(1));
    }

    @Test
    @DisplayName("Faille 1 - Interblocage : chacun a sa gauche, aucune droite n'est libre")
    void interblocage() throws Exception {
        for (int id = 1; id <= 5; id++) assertTrue(s.prendre(id, id));
        for (int id = 1; id <= 5; id++) assertFalse(s.estLibre(id % 5 + 1));   // attente circulaire
    }

    @RepeatedTest(5)
    @DisplayName("Faille 2 - Condition de course : la meme fourchette donnee a plusieurs")
    void conditionDeCourse() throws Exception {
        SuperviseurController lent = new SuperviseurController(5, 20);
        List<Integer> obtenue = new ArrayList<>();
        List<Thread> threads = new ArrayList<>();
        for (int id = 1; id <= 5; id++) {
            int p = id;
            threads.add(new Thread(() -> {
                try {
                    if (lent.prendre(1, p)) synchronized (obtenue) { obtenue.add(p); }
                } catch (InterruptedException ignored) { }
            }));
        }
        threads.forEach(Thread::start);
        for (Thread t : threads) t.join();
        assertTrue(obtenue.size() > 1, "F1 donnee a " + obtenue);
    }

    @Test
    @DisplayName("Faille 3 - 'libre' ne garantit pas qu'on l'obtiendra")
    void reponsePerimee() throws Exception {
        assertTrue(s.estLibre(2));      // P1 la voit libre
        assertTrue(s.estLibre(2));      // P2 aussi
        assertTrue(s.prendre(2, 1));
        assertFalse(s.prendre(2, 2));   // trop tard pour P2
    }

    @Test
    @DisplayName("Faille 4 - On peut rendre la fourchette d'un autre")
    void rendreLaFourchetteDunAutre() throws Exception {
        s.prendre(3, 3);
        s.rendre(3, 5);                 // P5 rend F3 a la place de P3
        assertTrue(s.prendre(3, 2));    // P2 la prend alors que P3 mange encore
    }

    @Test
    @DisplayName("Faille 5 - Aucun controle : un philosophe prend toutes les fourchettes")
    void aucunControle() throws Exception {
        for (int f = 1; f <= 5; f++) assertTrue(s.prendre(f, 1));
        s.toutes().forEach(e -> assertEquals(1, e.detenteur()));
    }
}
