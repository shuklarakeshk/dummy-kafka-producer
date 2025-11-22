package com.sonata.javawa.dummies.kafka;

import io.quarkus.runtime.Startup;
import io.smallrye.mutiny.Uni;
import io.smallrye.reactive.messaging.MutinyEmitter;
import io.smallrye.reactive.messaging.kafka.KafkaRecord;
import io.smallrye.reactive.messaging.kafka.api.KafkaMessageMetadata;
import io.smallrye.reactive.messaging.kafka.api.KafkaMetadataUtil;
import io.smallrye.reactive.messaging.kafka.api.OutgoingKafkaRecordMetadata;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.Response;
import org.eclipse.microprofile.reactive.messaging.Channel;
import org.eclipse.microprofile.reactive.messaging.Message;

@Path("/sendToKafka")
@Startup
public class DummySender {

    private final MutinyEmitter<String> emitter;
    public DummySender(@Channel("dummy-kafka-topic") MutinyEmitter<String> emitter)
    {
        this.emitter = emitter;
    }

    @Consumes("application/json")
    @Produces("text/plain")
    @POST
    public Uni<Response> sendDummyMessage(MessageToSend messageToSend) {
        var partition = messageToSend.partition();
        System.out.println("Sending message: " + messageToSend + " with partition: " + partition );
        return emitter.sendMessage(Message.of(messageToSend.message()).addMetadata(
                OutgoingKafkaRecordMetadata.builder().withPartition(partition).build())
        ).map(x -> Response.ok().build());
    }
}
