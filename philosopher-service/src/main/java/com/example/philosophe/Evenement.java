package com.example.philosophe;

// Message JSON du topic Kafka. type : HUNGRY, EATING, DONE, PREND_FOURCHETTE, REND_FOURCHETTE
public record Evenement(int philosophe, String type, long horloge, int fourchette) {}
