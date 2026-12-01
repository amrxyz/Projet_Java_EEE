package com.example.philosophe;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

import java.util.List;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.springframework.kafka.core.KafkaTemplate;

// JUnit 5 + Mockito : Kafka et le superviseur sont remplaces par des mocks
class PhilosopheTest {

    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
    private final ClientSuperviseur superviseur = mock(ClientSuperviseur.class);

    @Test
    void partie1_envoieHungryEatingDoneAvecHorloge123() {
        new Philosophe(2, 5, "GATE", kafka, null, null, 0, 0, 0).unCycle();

        ArgumentCaptor<Evenement> e = ArgumentCaptor.forClass(Evenement.class);
        verify(kafka, times(3)).send(eq(Philosophe.TOPIC), eq("2"), e.capture());
        assertEquals(List.of("HUNGRY", "EATING", "DONE"), e.getAllValues().stream().map(Evenement::type).toList());
        assertEquals(List.of(1L, 2L, 3L), e.getAllValues().stream().map(Evenement::horloge).toList());
    }

    @Test
    void partie2_gaucheDabordPuisDroite() {
        when(superviseur.estLibre(anyInt())).thenReturn(true);
        when(superviseur.prendre(anyInt(), eq(5))).thenReturn(true);
        Philosophe p = new Philosophe(5, 5, "SUPERVISE", kafka, superviseur, null, 0, 0, 0);   // gauche 5, droite 1

        p.unCycle();

        InOrder ordre = inOrder(superviseur);
        ordre.verify(superviseur).prendre(5, 5);
        ordre.verify(superviseur).prendre(1, 5);
        ordre.verify(superviseur).rendre(5, 5);
        ordre.verify(superviseur).rendre(1, 5);
        assertTrue(p.getEnMain().isEmpty());
    }

    @Test
    void partie2_redemandeTantQueLaFourchetteEstPrise() {
        when(superviseur.estLibre(1)).thenReturn(true);
        when(superviseur.estLibre(2)).thenReturn(false, false, true);
        when(superviseur.prendre(anyInt(), anyInt())).thenReturn(true);
        Philosophe p = new Philosophe(1, 5, "SUPERVISE", kafka, superviseur, null, 0, 0, 0);

        p.unCycle();

        verify(superviseur, times(3)).estLibre(2);
        assertEquals(1, p.getRepas());
    }

    @Test
    void partie2_gardeLaGaucheEnAttendantLaDroite() throws InterruptedException {
        when(superviseur.estLibre(1)).thenReturn(true);
        when(superviseur.estLibre(2)).thenReturn(false);   // jamais libre
        when(superviseur.prendre(1, 1)).thenReturn(true);
        Philosophe p = new Philosophe(1, 5, "SUPERVISE", kafka, superviseur, null, 0, 0, 0);

        Thread t = new Thread(p::unCycle);
        t.setDaemon(true);
        t.start();
        Thread.sleep(500);

        assertTrue(t.isAlive());                   // il attend toujours...
        assertEquals(List.of(1), p.getEnMain());   // ...en tenant F1 : cause de l'interblocage
        verify(superviseur, never()).rendre(anyInt(), anyInt());
    }

    @Test
    void partie32_demandeLesDeuxEnUneFoisPuisLesRend() {
        when(superviseur.prendreDeux(3, true)).thenReturn(false, true);
        Philosophe p = new Philosophe(3, 5, "AVEC_VERROU", kafka, superviseur, null, 0, 0, 0);

        p.unCycle();

        verify(superviseur, times(2)).prendreDeux(3, true);
        verify(superviseur).rendreDeux(3);
        assertEquals(1, p.getRepas());
    }

    @Test
    void distribue_attribueDeuxFourchettesPuisLesLibereApresAvoirPrevenuLeMoniteur() throws Exception {
        ProtocoleDistribue protocole = mock(ProtocoleDistribue.class);
        when(protocole.prendre()).thenReturn(new int[] {1, 4});     // fourchettes non voisines
        Philosophe p = new Philosophe(2, 5, "JETONS", kafka, null, protocole, 0, 0, 0);

        p.unCycle();

        InOrder ordre = inOrder(protocole, kafka);
        ordre.verify(protocole).prendre();
        ordre.verify(kafka).flush();                                // le moniteur sait avant la liberation
        ordre.verify(protocole).liberer();
        assertTrue(p.getEnMain().isEmpty());
    }

    @Test
    void erreur_protocoleDistribueEnEchec() throws Exception {
        ProtocoleDistribue protocole = mock(ProtocoleDistribue.class);
        when(protocole.prendre()).thenThrow(new java.io.IOException("ZooKeeper perdu"));
        Philosophe p = new Philosophe(2, 5, "ZOOKEEPER", kafka, null, protocole, 0, 0, 0);

        assertThrows(IllegalStateException.class, p::unCycle);
        assertEquals(0, p.getRepas());
    }

    @Test
    void resilience_superviseurArretePuisRelance() {
        // comme au TP2 : "que se passe-t-il si produit-service est arrete ?" => le philosophe reessaie
        when(superviseur.prendreDeux(1, true))
                .thenThrow(new org.springframework.web.client.ResourceAccessException("connexion refusee"))
                .thenReturn(true);
        Philosophe p = new Philosophe(1, 5, "AVEC_VERROU", kafka, superviseur, null, 0, 0, 0);

        p.unCycle();

        assertEquals(1, p.getRepas());
    }
}
