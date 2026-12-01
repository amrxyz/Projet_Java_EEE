package com.example.philosophe;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.*;

import java.util.Random;

import org.junit.jupiter.api.Test;

// Tests unitaires (JUnit 5 + Mockito) du protocole par jetons : le reseau est un mock.
class JetonsTest {

    private final Jetons.Reseau reseau = mock(Jetons.Reseau.class);

    private Jetons philosophe(int id) {
        Jetons p = new Jetons(id, 5);
        p.setReseau(reseau);
        return p;
    }

    @Test
    void attribution_deuxFourchettesDifferentesQuelconques() {
        Random hasard = new Random(1);
        boolean nonVoisines = false;
        for (int i = 0; i < 1000; i++) {
            int[] f = ProtocoleDistribue.attribuer(hasard, 5);
            assertTrue(f[0] >= 1 && f[0] <= 5 && f[1] >= 1 && f[1] <= 5 && f[0] != f[1]);
            int ecart = Math.abs(f[0] - f[1]);
            nonVoisines |= ecart == 2 || ecart == 3;
        }
        assertTrue(nonVoisines, "des fourchettes non voisines doivent pouvoir etre attribuees");
    }

    @Test
    void demande_estDiffuseeAvecIdEtHorlogeLogique() {
        Jetons.Demande d = philosophe(2).demander(2, 4);
        assertEquals(new Jetons.Demande(2, 1, 2, 4), d);
        verify(reseau).diffuserDemande(d);
    }

    @Test
    void jetonDonneALaDemandeQuiEnABesoin() {
        Jetons p = philosophe(1);                                  // detient le jeton 1
        p.recevoirDemande(new Jetons.Demande(3, 1, 1, 4));
        verify(reseau).envoyerJeton(3, 1, 1);
        assertFalse(p.aLeJeton(1));
    }

    @Test
    void demandesSimultanees_laPlusAncienneEstServie() {
        Jetons p = philosophe(5);
        p.recevoirJeton(2, 4);
        verify(reseau, never()).envoyerJeton(anyInt(), anyInt(), anyLong());
        p.recevoirJeton(2, 4);                                     // doublon
        p.demander(5, 2);                                          // horloge 1
        p.recevoirDemande(new Jetons.Demande(1, 1, 2, 3));         // meme horloge : le plus petit id passe avant
        verify(reseau).envoyerJeton(1, 2, 5);
        assertTrue(p.aLeJeton(5));
    }

    @Test
    void onGardeSesJetonsPendantLeRepas_puisOnLesDonne() {
        Jetons p = philosophe(2);
        p.recevoirJeton(4, 1);
        Jetons.Demande moi = p.demander(2, 4);
        assertTrue(p.peutManger());
        p.recevoirDemande(new Jetons.Demande(1, 0 + 1, 2, 5));     // plus ancienne, mais je mange
        verify(reseau, never()).envoyerJeton(anyInt(), anyInt(), anyLong());
        p.liberer();
        verify(reseau).diffuserFin(moi);
        verify(reseau).envoyerJeton(1, 2, 1);
    }

    @Test
    void vieilleDemandeRetransmiseApresSaFin_ignoree() {
        Jetons p = philosophe(1);
        Jetons.Demande ancienne = new Jetons.Demande(3, 4, 1, 2);
        p.recevoirFin(ancienne);
        p.recevoirDemande(ancienne);                               // arrive en retard
        verify(reseau, never()).envoyerJeton(anyInt(), anyInt(), anyLong());
        assertTrue(p.aLeJeton(1));
    }

    @Test
    void retransmission_unJetonRecuDeuxFoisNeSeDedoublePas() {
        Jetons p = philosophe(2);
        p.recevoirJeton(3, 5);                                     // passage n°5
        p.recevoirDemande(new Jetons.Demande(3, 1, 3, 4));         // je passe F3 (passage n°6)
        p.recevoirJeton(3, 5);                                     // le passage n°5 arrive une 2e fois
        assertFalse(p.aLeJeton(3), "doublon accepte : F3 existerait en deux exemplaires");
        verify(reseau, times(1)).envoyerJeton(3, 3, 6);
    }
}
