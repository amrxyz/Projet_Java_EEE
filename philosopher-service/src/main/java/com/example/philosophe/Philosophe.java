package com.example.philosophe;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.client.RestClientException;

// Boucle infinie Penser -> Avoir faim -> Manger. Facon d'obtenir les fourchettes selon le mode :
//   GATE        partie 1   : pas de fourchettes
//   SUPERVISE   partie 2   : une par une au superviseur (naif => interblocage)
//   SANS_VERROU partie 3.1 : les deux d'un coup au superviseur, sans verrou
//   AVEC_VERROU partie 3.2 : les deux d'un coup au superviseur, avec verrou
//   JETONS      partie 3.3 : protocole distribue par jetons, sans superviseur
public class Philosophe {

    public static final String TOPIC = "philosophes-evenements";

    private final int id, gauche, droite, penserMax, mangerMax, pause;
    private final String mode;
    private final KafkaTemplate<String, Object> kafka;
    private final ClientSuperviseur superviseur;
    private final Jetons jetons;
    private final Random hasard = new Random();

    private long horloge = 0;   // horloge logique locale : +1 a chaque evenement
    private int repas = 0;
    private final List<Integer> enMain = new ArrayList<>();

    public Philosophe(int id, int n, String mode, KafkaTemplate<String, Object> kafka, ClientSuperviseur superviseur,
                      Jetons jetons, int penserMax, int mangerMax, int pause) {
        this.id = id;
        this.gauche = id;
        this.droite = id % n + 1;
        this.mode = mode;
        this.kafka = kafka;
        this.superviseur = superviseur;
        this.jetons = jetons;
        this.penserMax = penserMax;
        this.mangerMax = mangerMax;
        this.pause = pause;
    }

    public void boucle() {
        while (true) unCycle();
    }

    public void unCycle() {
        etat("reflechit");
        dormir(hasard.nextInt(penserMax + 1));
        etat("a faim");
        envoyer("HUNGRY", 0);
        switch (mode) {
            case "SUPERVISE" -> {
                prendre(gauche);
                dormir(pause);    // les voisins prennent aussi leur gauche...
                prendre(droite);  // ...et on attend la droite EN GARDANT la gauche => interblocage
            }
            case "SANS_VERROU", "AVEC_VERROU" -> {
                while (!demanderLesDeux()) dormir(200);
                tenir(gauche, droite);
            }
            case "JETONS" -> {
                jetons.demander();
                while (!jetons.peutManger()) dormir(20);
                tenir(gauche, droite);
            }
            default -> { }
        }
        etat("mange (repas " + ++repas + ")");
        envoyer("EATING", 0);
        dormir(hasard.nextInt(mangerMax + 1));
        for (int f : new ArrayList<>(enMain)) {
            if (mode.equals("SUPERVISE")) superviseur.rendre(f, id);
            enMain.remove(Integer.valueOf(f));
            envoyer("REND_FOURCHETTE", f);
        }
        if (mode.endsWith("VERROU")) superviseur.rendreDeux(id);
        if (mode.equals("JETONS")) jetons.liberer();
        envoyer("DONE", 0);
    }

    // Partie 2 : attente active, on redemande toutes les 200 ms
    private void prendre(int f) {
        while (true) {
            try {
                if (superviseur.estLibre(f) && superviseur.prendre(f, id)) {
                    tenir(f);
                    return;
                }
            } catch (RestClientException e) {
                etat("superviseur injoignable, je reessaie...");
            }
            dormir(200);
        }
    }

    private boolean demanderLesDeux() {
        try {
            return superviseur.prendreDeux(id, mode.equals("AVEC_VERROU"));
        } catch (RestClientException e) {
            etat("superviseur injoignable, je reessaie...");
            return false;
        }
    }

    private void tenir(int... fourchettes) {
        for (int f : fourchettes) {
            enMain.add(f);
            etat("prend la fourchette " + f);
            envoyer("PREND_FOURCHETTE", f);
        }
    }

    // Cle = id : tous les messages d'un philosophe vont dans la meme partition (ordre conserve)
    private void envoyer(String type, int fourchette) {
        kafka.send(TOPIC, String.valueOf(id), new Evenement(id, type, ++horloge, fourchette));
    }

    private void etat(String texte) {
        System.out.println("Philosophe " + id + " " + texte);
    }

    private void dormir(int ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }

    public int getRepas() { return repas; }
    public List<Integer> getEnMain() { return enMain; }
}
