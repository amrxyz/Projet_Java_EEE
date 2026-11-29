package com.example.philosophe;

import org.springframework.web.client.RestClient;

// Appels REST vers le supervisor-service (comme client-service -> produit-service au TP2)
public class ClientSuperviseur {

    private final RestClient rest;

    public ClientSuperviseur(String url) {
        rest = RestClient.create(url);
    }

    // Partie 2 : une fourchette a la fois
    public boolean estLibre(int f) {
        return Boolean.TRUE.equals(rest.get().uri("/fourchettes/" + f).retrieve().body(Boolean.class));
    }

    public boolean prendre(int f, int id) {
        return Boolean.TRUE.equals(rest.post().uri("/fourchettes/" + f + "/prendre/" + id).retrieve().body(Boolean.class));
    }

    public void rendre(int f, int id) {
        rest.post().uri("/fourchettes/" + f + "/rendre/" + id).retrieve().toBodilessEntity();
    }

    // Partie 3.1 / 3.2 : les deux fourchettes en une seule requete
    public boolean prendreDeux(int id, boolean verrou) {
        String uri = "/deux/" + id + (verrou ? "/avec-verrou" : "/sans-verrou");
        return Boolean.TRUE.equals(rest.post().uri(uri).retrieve().body(Boolean.class));
    }

    public void rendreDeux(int id) {
        rest.post().uri("/deux/" + id + "/rendre").retrieve().toBodilessEntity();
    }
}
