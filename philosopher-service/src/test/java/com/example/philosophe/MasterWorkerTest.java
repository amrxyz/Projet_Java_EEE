package com.example.philosophe;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.util.ReflectionTestUtils;

// Partie 5 : calcul distribue = calcul sequentiel ; relance d'un Worker en panne ; doublons ignores.
class MasterWorkerTest {

    @Test
    void degresDistribuesIdentiquesAuSequentiel_sansDoubleComptage() {
        List<int[]> g = Graphe.aleatoire(500, 5000);
        Map<Integer, Integer> total = new HashMap<>();
        for (List<int[]> partie : Graphe.decouper(g, 4)) {          // 4 Workers
            Graphe.degres(partie).forEach((k, v) -> total.merge(k, v, Integer::sum));
        }
        assertEquals(Graphe.degres(g), total);
        assertEquals(2 * 5000, total.values().stream().mapToInt(Integer::intValue).sum());   // somme des degres = 2 x aretes
    }

    @Test
    @SuppressWarnings("unchecked")
    void resilience_aucunWorker_leMasterAbandonneAvecUneErreur() {
        Master master = new Master(mock(KafkaTemplate.class));       // personne ne repond
        ReflectionTestUtils.setField(master, "relance", 20L);
        ReflectionTestUtils.setField(master, "relancesMax", 2);
        List<Graphe.Tache> taches = List.of(new Graphe.Tache("c2", 0, "DEGRE", List.of(), Set.of()));
        assertThrows(org.springframework.web.server.ResponseStatusException.class, () -> master.executer(taches));
    }

    @Test
    void accessibilite() {
        List<int[]> g = List.of(new int[] {1, 2}, new int[] {2, 3}, new int[] {4, 1});
        assertTrue(Graphe.accessible(g, 1, 3));
        assertFalse(Graphe.accessible(g, 3, 1));   // graphe oriente
        assertEquals(Set.of(2), Graphe.successeurs(g, Set.of(1)));
    }

    @Test
    @SuppressWarnings("unchecked")
    void resilience_workerEnPanne_tacheRelancee_etResultatEnRetardIgnore() throws Exception {
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        Master master = new Master(kafka);
        ReflectionTestUtils.setField(master, "relance", 200L);
        List<Graphe.Tache> taches = new ArrayList<>();
        for (int i = 0; i < 3; i++) taches.add(new Graphe.Tache("c1", i, "DEGRE", List.of(new int[] {i, 9}), Set.of()));

        // Les Workers repondent aux taches 0 et 1. Celui de la tache 2 est en panne : il ne repond qu'a la relance.
        int[] envois = new int[3];
        when(kafka.send(eq("graphe-taches"), anyInt(), anyString(), any())).thenAnswer(a -> {
            Graphe.Tache t = a.getArgument(3);
            if (t.numero() < 2 || ++envois[2] > 1) {
                master.recevoir(new Graphe.Resultat("c1", t.numero(), Graphe.degres(t.aretes()), Set.of()));
                master.recevoir(new Graphe.Resultat("c1", t.numero(), Map.of(9, 1000), Set.of()));   // doublon tardif
            }
            return null;
        });

        List<Graphe.Resultat> resultats = master.executer(taches);

        verify(kafka, times(2)).send(eq("graphe-taches"), eq(2), eq("2"), any());   // la tache 2 a ete relancee
        Map<Integer, Integer> total = new HashMap<>();
        resultats.forEach(r -> r.degres().forEach((k, v) -> total.merge(k, v, Integer::sum)));
        assertEquals(3, total.get(9));                                       // le doublon n'a pas ete compte
    }
}
