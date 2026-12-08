package com.jorge.proyecto.scheduler;

import com.jorge.proyecto.client.UsgsFeedClient;
import com.jorge.proyecto.event.EarthquakeEvent;
import com.jorge.proyecto.producer.EarthquakeProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

@Component
public class EarthquakePoller {
    private static final Logger log = LoggerFactory.getLogger(EarthquakePoller.class);

    private final UsgsFeedClient client;
    private final EarthquakeProducer producer;
    private final Map<String, Long> seen = new HashMap<>();

    public EarthquakePoller(UsgsFeedClient client, EarthquakeProducer producer) {
        this.client = client;
        this.producer = producer;
    }

    @Scheduled(fixedDelayString = "${usgs.poll-interval-ms}")
    public void consult() {
        try {
            List<EarthquakeEvent> eventos = client.fetch();
            int news = 0;
            for (EarthquakeEvent e : eventos) {
                Long anterior = seen.get(e.id());
                if (anterior == null || e.updated() > anterior) {
                    producer.publish(e);
                    seen.put(e.id(), e.updated());
                    news++;
                }
            }
            Set<String> idsActuales = eventos.stream().map(EarthquakeEvent::id).collect(Collectors.toSet());
            seen.keySet().retainAll(idsActuales);
        } catch (Exception ex) {
            log.error("No se pudo consultar", ex);
        }
    }
}
