package com.example.philosophe;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeSet;

/*
 * Partie 3.3 : protocole distribue par jetons, SANS superviseur (version distribuee du TP2).
 *
 * - Le philosophe i gere au depart le jeton de la fourchette i.
 * - Regle d'attribution : le philosophe i mange avec les fourchettes i et i % n + 1.
 * - Avoir faim = diffuser a tous une DEMANDE (id, horloge de Lamport).
 * - Toutes les demandes sont memorisees et classees par (horloge, id) : un ordre total, le meme partout.
 * - Regle de transfert : un jeton va a la demande LA PLUS ANCIENNE qui en a besoin
 *   (sauf si son detenteur est en train de manger avec).
 *   => pas d'interblocage (la plus ancienne demande finit toujours par avoir ses 2 jetons)
 *   => pas de famine / equite (toute demande devient un jour la plus ancienne).
 * - On mange seulement avec les 2 jetons => une fourchette n'est jamais utilisee par deux philosophes.
 * - Retransmission : chaque passage d'un jeton porte un numero ; un jeton recu deux fois est ignore.
 */
public class Jetons {

    public record Demande(int id, long horloge) {}

    public interface Reseau {
        void diffuserDemande(Demande d);
        void diffuserFin(int id);
        void envoyerJeton(int destinataire, int fourchette, long numero);
    }

    private final int id, f1, f2, n;
    private Reseau reseau;
    private final Map<Integer, Long> jetons = new HashMap<>();   // fourchette -> numero de passage
    private final Map<Integer, Long> dejaVu = new HashMap<>();
    private final TreeSet<Demande> demandes =
            new TreeSet<>(Comparator.comparingLong(Demande::horloge).thenComparingInt(Demande::id));
    private Demande maDemande;
    private boolean mange;
    private long horloge = 0;

    public Jetons(int id, int n) {
        this.id = id;
        this.n = n;
        f1 = id;
        f2 = id % n + 1;
        jetons.put(id, 0L);
    }

    public void setReseau(Reseau reseau) { this.reseau = reseau; }

    public void demander() {
        synchronized (this) {
            maDemande = new Demande(id, ++horloge);
            demandes.add(maDemande);
        }
        reseau.diffuserDemande(maDemande);
        distribuer();
    }

    public synchronized boolean peutManger() {
        mange = jetons.containsKey(f1) && jetons.containsKey(f2);
        return mange;
    }

    public void liberer() {
        synchronized (this) {
            mange = false;
            demandes.remove(maDemande);
        }
        reseau.diffuserFin(id);
        distribuer();
    }

    public void recevoirDemande(Demande d) {
        synchronized (this) {
            horloge = Math.max(horloge, d.horloge()) + 1;   // regle de Lamport
            demandes.add(d);
        }
        distribuer();
    }

    public void recevoirFin(int autre) {
        synchronized (this) { demandes.removeIf(d -> d.id() == autre); }
        distribuer();
    }

    public void recevoirJeton(int f, long numero) {
        synchronized (this) {
            if (numero <= dejaVu.getOrDefault(f, -1L)) return;   // doublon (retransmission) : ignore
            dejaVu.put(f, numero);
            jetons.put(f, numero);
        }
        distribuer();
    }

    // Donne chaque jeton a la plus ancienne demande qui en a besoin. Les envois se font HORS du verrou.
    private void distribuer() {
        Map<Integer, long[]> envois = new HashMap<>();   // fourchette -> {destinataire, numero}
        synchronized (this) {
            for (int f : new ArrayList<>(jetons.keySet())) {
                if (mange && (f == f1 || f == f2)) continue;
                for (Demande d : demandes) {
                    if (f == d.id() || f == d.id() % n + 1) {          // cette demande a besoin de f
                        if (d.id() != id) envois.put(f, new long[] {d.id(), jetons.remove(f) + 1});
                        break;
                    }
                }
            }
        }
        envois.forEach((f, e) -> reseau.envoyerJeton((int) e[0], f, e[1]));
    }

    public synchronized boolean aLeJeton(int f) { return jetons.containsKey(f); }
}
