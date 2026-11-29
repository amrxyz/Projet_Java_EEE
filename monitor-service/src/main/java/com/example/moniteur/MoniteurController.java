package com.example.moniteur;

import java.util.List;

import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

// API lue par le tableau de bord (static/index.html)
@RestController
public class MoniteurController {

    private final Moniteur moniteur;

    public MoniteurController(Moniteur moniteur) {
        this.moniteur = moniteur;
    }

    @GetMapping("/etat")
    public Moniteur.TableauDeBord etat() { return moniteur.tableauDeBord(); }

    @GetMapping("/historique/{id}")
    public List<Evenement> historique(@PathVariable int id) { return moniteur.historique(id); }

    @DeleteMapping("/etat")
    public void vider() { moniteur.vider(); }
}
