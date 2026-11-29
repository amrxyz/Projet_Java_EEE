package com.example.moniteur;

// Meme JSON que dans philosopher-service (chaque micro-service a sa classe, comme au TP Kafka)
public record Evenement(int philosophe, String type, long horloge, int fourchette) {}
