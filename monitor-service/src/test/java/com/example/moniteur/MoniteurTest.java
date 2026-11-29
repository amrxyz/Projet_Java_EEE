package com.example.moniteur;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.junit.jupiter.api.Test;

// On appelle directement la methode du listener : pas besoin de Kafka
class MoniteurTest {

    private final Moniteur m = new Moniteur();

    private void recu(int id, String type, long horloge, int fourchette) {
        m.recevoir(new Evenement(id, type, horloge, fourchette));
    }

    @Test
    void historiqueTrieParHorloge() {
        recu(1, "EATING", 2, 0);
        recu(1, "HUNGRY", 1, 0);
        recu(1, "DONE", 3, 0);
        assertEquals(List.of("HUNGRY", "EATING", "DONE"), m.historique(1).stream().map(Evenement::type).toList());
    }

    @Test
    void etatEtRepas() {
        recu(3, "HUNGRY", 1, 0);
        recu(3, "EATING", 2, 0);
        assertEquals("MANGE", m.etatPhilosophe(3).etat());
        assertEquals(1, m.etatPhilosophe(3).repas());
    }

    @Test
    void partie1_plusieursMangentEnMemeTemps() {
        for (int id = 1; id <= 3; id++) recu(id, "EATING", 1, 0);
        assertEquals(3, m.tableauDeBord().mangentMaintenant());
        assertEquals(3, m.tableauDeBord().maxMangentEnMemeTemps());
    }

    @Test
    void trouDansLHorloge() {
        recu(2, "HUNGRY", 1, 0);
        recu(2, "DONE", 3, 0);   // horloge 2 manquante
        assertEquals(1, m.etatPhilosophe(2).trous());
    }

    @Test
    void fourchettesTenues() {
        recu(1, "PREND_FOURCHETTE", 1, 1);
        recu(1, "PREND_FOURCHETTE", 2, 2);
        recu(1, "REND_FOURCHETTE", 3, 1);
        assertEquals(List.of(2), m.etatPhilosophe(1).fourchettes());
    }

    @Test
    void pasDInterblocageSiQuelquUnMange() {
        recu(1, "PREND_FOURCHETTE", 1, 1);
        recu(2, "EATING", 1, 0);
        assertFalse(m.tableauDeBord().interblocage());
    }
}
