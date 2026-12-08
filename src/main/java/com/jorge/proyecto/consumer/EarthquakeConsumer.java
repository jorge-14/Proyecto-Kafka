package com.jorge.proyecto.consumer;

import com.jorge.proyecto.event.EarthquakeEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class EarthquakeConsumer {
    private static final Logger log = LoggerFactory.getLogger(EarthquakeConsumer.class);

    @KafkaListener(topics = "${sismos.topic}")
    public void consumir(EarthquakeEvent e) {
        log.info("CONSUMIENDO | id={} | place={} | latitude={} longitude={} depthKm={}km | magnitude={}",
                e.id(), e.place(), e.latitude(), e.longitude(), e.depthKm(), e.magnitude());
    }
}
