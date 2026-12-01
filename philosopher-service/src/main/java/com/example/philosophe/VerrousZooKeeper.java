package com.example.philosophe;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.recipes.locks.InterProcessMutex;
import org.apache.curator.retry.ExponentialBackoffRetry;

// Partie 3.4 : un verrou distribue ZooKeeper (recette InterProcessMutex de Curator) par fourchette.
// - Exclusion mutuelle : un seul client a la fois detient /fourchettes/f.
// - Pas d'interblocage : verrous pris dans l'ordre croissant des numeros (pas d'attente circulaire).
// - Equite : ZooKeeper sert les demandeurs d'un verrou dans leur ordre d'arrivee.
// - Panne : le noeud du verrou est ephemere, ZooKeeper le supprime si le philosophe disparait.
public class VerrousZooKeeper implements ProtocoleDistribue, AutoCloseable {

    private final CuratorFramework zk;
    private final int n;
    private final Random hasard = new Random();
    private final List<InterProcessMutex> tenus = new ArrayList<>();

    public VerrousZooKeeper(String adresse, int n) {
        this.n = n;
        zk = CuratorFrameworkFactory.newClient(adresse, new ExponentialBackoffRetry(200, 10));
        zk.start();
    }

    @Override
    public int[] prendre() throws Exception {
        int[] f = ProtocoleDistribue.attribuer(hasard, n);   // meme regle que les jetons
        Arrays.sort(f);
        for (int fourchette : f) {
            InterProcessMutex verrou = new InterProcessMutex(zk, "/fourchettes/" + fourchette);
            verrou.acquire();
            tenus.add(verrou);
        }
        return f;
    }

    @Override
    public void liberer() throws Exception {
        while (!tenus.isEmpty()) tenus.remove(tenus.size() - 1).release();
    }

    @Override
    public void close() { zk.close(); }
}
