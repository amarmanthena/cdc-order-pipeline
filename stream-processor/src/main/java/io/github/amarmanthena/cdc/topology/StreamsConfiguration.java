package io.github.amarmanthena.cdc.topology;

import io.github.amarmanthena.cdc.Topics;
import org.apache.kafka.streams.StreamsBuilder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;

@Configuration
@EnableKafkaStreams
public class StreamsConfiguration {

    @Autowired
    void buildPipeline(StreamsBuilder builder, Topics topics) {
        new OrderPipelineTopology().build(builder, topics);
    }
}
