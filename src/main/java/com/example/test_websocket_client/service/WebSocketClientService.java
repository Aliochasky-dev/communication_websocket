package com.example.test_websocket_client.service;

import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.socket.client.ReactorNettyWebSocketClient;
import org.springframework.web.reactive.socket.WebSocketMessage;
import reactor.core.publisher.Flux;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

@Service
public class WebSocketClientService {

    private final String serverUrl = "ws://localhost:8080/chat";

    @EventListener(ApplicationReadyEvent.class)
    public void connectAndSendFile() {
        ReactorNettyWebSocketClient client = new ReactorNettyWebSocketClient();

        // === CHANGE LE CHEMIN DE TON FICHIER ICI ===
        Path filePath = Paths.get("/home/alyosha/Images/pexels-babydov-7788187.jpg"); // ← mets ton vrai fichier ici
        // =========================================

        if (!Files.exists(filePath)) {
            System.err.println("=== CLIENT === Fichier non trouvé : " + filePath);
            return;
        }

        client.execute(
                        URI.create(serverUrl),
                        session -> {
                            System.out.println("=== CLIENT === Connecté ! Envoi du fichier : " + filePath.getFileName());

                            try {
                                byte[] fileBytes = Files.readAllBytes(filePath);
                                String fileName = filePath.getFileName().toString();
                                long fileSize = fileBytes.length;
                                String mimeType = Files.probeContentType(filePath);
                                if (mimeType == null) mimeType = "application/octet-stream";

                                int chunkSize = 1024 * 1024; // 1 Mo
                                int totalChunks = (int) Math.ceil((double) fileSize / chunkSize);

                                // Métadonnées en texte
                                String metadata = String.format(
                                        "{\"fileName\":\"%s\",\"fileSize\":%d,\"totalChunks\":%d,\"mimeType\":\"%s\"}",
                                        fileName, fileSize, totalChunks, mimeType
                                );

                                // Flux pour les métadonnées
                                Flux<WebSocketMessage> metadataFlux = Flux.just(session.textMessage(metadata));

                                // Flux pour les chunks binaires
                                Flux<WebSocketMessage> chunksFlux = Flux.range(0, totalChunks)
                                        .map(i -> {
                                            int start = i * chunkSize;
                                            int length = Math.min(chunkSize, fileBytes.length - start);
                                            byte[] chunk = new byte[length];
                                            System.arraycopy(fileBytes, start, chunk, 0, length);
                                            System.out.println("=== CLIENT === Envoi chunk " + (i + 1) + "/" + totalChunks + " (" + length + " bytes)");
                                            return session.binaryMessage(factory -> factory.wrap(chunk));
                                        });

                                // Envoi : métadonnées + chunks
                                Flux<WebSocketMessage> outgoing = Flux.concat(metadataFlux, chunksFlux);

                                return session.send(outgoing)
                                        .thenMany(session.receive()
                                                .doOnNext(msg -> {
                                                    if (msg.getType() == WebSocketMessage.Type.TEXT) {
                                                        System.out.println("=== CLIENT === Réponse serveur : " + msg.getPayloadAsText());
                                                    }
                                                    // On ne lit pas le payload binaire ici pour éviter de consommer de la mémoire
                                                }))
                                        .then();

                            } catch (IOException e) {
                                e.printStackTrace();
                                return session.close();
                            }
                        })
                .doOnError(e -> System.out.println("=== CLIENT === Erreur de connexion : " + e.getMessage()))
                .subscribe();
    }
}