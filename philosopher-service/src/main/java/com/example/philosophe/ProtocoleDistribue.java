package com.example.philosophe;

// Obtenir deux fourchettes SANS superviseur : jetons (partie 3.3) ou ZooKeeper (partie 3.4)
public interface ProtocoleDistribue {

    // attend d'avoir les deux fourchettes attribuees, puis renvoie leurs numeros
    int[] prendre() throws Exception;

    void liberer() throws Exception;

    // Regle d'attribution automatique : deux fourchettes differentes QUELCONQUES (pas forcement voisines),
    // tirees au hasard a chaque demande
    static int[] attribuer(java.util.Random hasard, int n) {
        int f1 = 1 + hasard.nextInt(n);
        int f2 = (f1 - 1 + 1 + hasard.nextInt(n - 1)) % n + 1;
        return new int[] {f1, f2};
    }
}
