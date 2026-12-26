package fraud;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import java.time.Duration;
import java.util.Arrays;
import java.util.Properties;

public class AlertConsumer
{
    public static void main(String[] args)
    {
        String bs;
        Properties p;
        KafkaConsumer<String,String> cs;
        ConsumerRecords<String,String> rs;
        bs="localhost:9092";
        if(args.length>0)
        {
            bs=args[0];
        }
        p=new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,bs);
        p.put(ConsumerConfig.GROUP_ID_CONFIG,"alert-viewer");

        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,"earliest");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,StringDeserializer.class.getName());
        cs=new KafkaConsumer<>(p);
        cs.subscribe(Arrays.asList("fraud-alerts"));
        System.out.println("waiting for alerts");

        for(;;)
        {
            rs=cs.poll(Duration.ofSeconds(1));
            rs.forEach(r->
            {
                System.out.println("[FRAUD] card="+r.key()+" "+r.value());
            });
        }
    }
}
