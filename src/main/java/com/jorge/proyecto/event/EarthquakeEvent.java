package com.jorge.proyecto.event;

public record EarthquakeEvent(String id, Double magnitude, String place, String title, String type,
                              Long time, Long updated, Double longitude, Double latitude,
                              Double depthKm, String url) {
}
