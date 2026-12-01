package com.example.philosophe;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import java.util.TreeSet;

/*
 * Partie 3.3 : protocole distribue par jetons, SANS superviseur.
 *
 * - Le philosophe i gere au depart le jeton de la fourchette i.
 * - Regle d'attribution : a chaque demande, deux fourchettes quelconques (voir ProtocoleDistribue.attribuer).
 * - Avoir faim = diffuser a tous une DEMANDE (id, horloge de Lamport, fourchettes).
 * - Les demandes sont memorisees et classees par (horloge, id) : un ordre total, le meme partout.
 * - Regle de transfert : un jeton va a la demande LA PLUS ANCIENNE qui en a besoin
 *   (sauf si son detenteur est en train de manger avec).
 *   => pas d'interblocage (la plus ancienne demande finit toujours par avoir ses 2 jetons)
 *   => pas de famine / equite (toute demande devient un jour la plus ancienne).
 * - On mange seulement avec les 2 jetons => une fourchette n'est jamais utilisee par deux philosophes.
 * - Retransmission : chaque passage d'un jeton porte un numero ; un jeton recu deux fois est ignore.
 * - Les envois ne bloquent pas et restent dans l'ordre pour chaque destinataire : celui-ci apprend
 *   toujours la FIN d'une demande avant de recevoir un jeton envoye apres cette fin.
 */
public class Jetons implements ProtocoleDistribue {

    public record Demande(int id, long horloge, int f1, int f2) {
        boolean veut(int f) { return f == f1 || f == f2; }
    }

    // Les trois methodes rendent la main tout de suite et conservent l'ordre par destinataire
    public interface Reseau {
        void diffuserDemande(Demande d);
        void diffuserFin(Demande d);
        void envoyerJeton(int destinataire, int fourchette, long numero);
    }

    private final int id, n;
    private final Random hasard = new Random();
    private Reseau reseau;
    private final Map<Integer, Long> jetons = new HashMap<>();   // fourchette -> numero de passage
    private final Map<Integer, Long> dejaVu = new HashMap<>();
    private final Map<Integer, Long> finies = new HashMap<>();   // philosophe -> horloge de sa derniere demande finie
    private final TreeSet<Demande> demandes =
            new TreeSet<>(Comparator.comparingLong(Demande::horloge).thenComparingInt(Demande::id));
    private Demande maDemande;
    private boolean mange;
    private long horloge = 0;

    public Jetons(int id, int n) {
        this.id = id;
        this.n = n;
        jetons.put(id, 0L);
    }

    public void setReseau(Reseau reseau) { this.reseau = reseau; }

    @Override
    public int[] prendre() throws InterruptedException {
        Demande d = demander();
        while (!peutManger()) Thread.sleep(10);
        return new int[] {d.f1(), d.f2()};
    }

    public synchronized Demande demander() {
        int[] f = ProtocoleDistribue.attribuer(hasard, n);
        return demander(f[0], f[1]);
    }

    public synchronized Demande demander(int f1, int f2) {
        maDemande = new Demande(id, ++horloge, f1, f2);
        demandes.add(maDemande);
        reseau.diffuserDemande(maDemande);
        distribuer();
        return maDemande;
    }

    public synchronized boolean peutManger() {
        if (maDemande != null && jetons.containsKey(maDemande.f1()) && jetons.containsKey(maDemande.f2())) mange = true;
        return mange;
    }

    @Override
    public synchronized void liberer() {
        mange = false;
        demandes.remove(maDemande);
        reseau.diffuserFin(maDemande);   // place dans les files AVANT les jetons envoyes ensuite
        maDemande = null;
        distribuer();
    }

    public synchronized void recevoirDemande(Demande d) {
        horloge = Math.max(horloge, d.horloge()) + 1;   // regle de Lamport
        if (d.horloge() > finies.getOrDefault(d.id(), 0L)) demandes.add(d);   // sinon : vieux message retransmis
        distribuer();
    }

    public synchronized void recevoirFin(Demande fin) {
        finies.merge(fin.id(), fin.horloge(), Math::max);
        demandes.removeIf(d -> d.id() == fin.id() && d.horloge() <= fin.horloge());
        distribuer();
    }

    public synchronized void recevoirJeton(int f, long numero) {
        if (numero <= dejaVu.getOrDefault(f, -1L)) return;   // doublon (retransmission) : ignore
        dejaVu.put(f, numero);
        jetons.put(f, numero);
        distribuer();
    }

    // Donne chaque jeton a la plus ancienne demande qui en a besoin
    private void distribuer() {
        for (int f : new ArrayList<>(jetons.keySet())) {
            if (mange && maDemande.veut(f)) continue;
            demandes.stream().filter(d -> d.veut(f)).findFirst()
                    .filter(d -> d.id() != id)
                    .ifPresent(d -> reseau.envoyerJeton(d.id(), f, jetons.remove(f) + 1));
        }
    }

    public synchronized boolean aLeJeton(int f) { return jetons.containsKey(f); }
}
