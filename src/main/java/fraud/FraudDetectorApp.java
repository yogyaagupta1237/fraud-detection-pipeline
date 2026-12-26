package fraud;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.TimeWindows;
import java.time.Duration;
import java.util.Properties;

public class FraudDetectorApp
{
    static ObjectMapper om=new ObjectMapper();
    static double big=10000;
    static int lim=5;

    public static void main(String[] args)
    {
        String bs;
        Properties p;
        KafkaStreams ks;
        bs="localhost:9092";
        if(args.length>0)
        {
            bs=args[0];
        }
        p=new Properties();

        p.put(StreamsConfig.APPLICATION_ID_CONFIG,"fraud-detector");
        p.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,bs);
        p.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG,Serdes.StringSerde.class);
        p.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG,Serdes.StringSerde.class);
        p.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG,0);
        ks=new KafkaStreams(top(),p);
        Runtime.getRuntime().addShutdownHook(new Thread(ks::close));
        ks.start();
        System.out.println("detector running");
    }

    static Topology top()
    {
        StreamsBuilder b;
        KStream<String, String> tx,hi,vel,geo;
        b=new StreamsBuilder();
        tx=b.stream("transactions",Consumed.with(Serdes.String(),Serdes.String()));

        hi=tx.filter((k,v)->rd(v).path("amount").asDouble()>=big)
            .mapValues(v->al("HIGH_AMOUNT",rd(v).path("cardId").asText(),"amount >= "+(long)big));
        vel=tx.groupByKey()
            .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(1)))
            .count()
            .toStream()
            .filter((k,c)->c!=null && c==lim)
            .map((k,c)->KeyValue.pair(k.key(),al("VELOCITY",k.key(),c+" txns in 1 min")));
        geo=tx.groupByKey()
            .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(10)))
            .aggregate(()->"",(k,v,a)->
            {
                String c,l;
                c=rd(v).path("country").asText();
                if(a.isEmpty())
                {
                    return c+"#0";
                }
                l=a.substring(0,a.indexOf('#'));
                if((","+l+",").contains(","+c+","))
                {
                    return l+"#0";
                }
                return l+","+c+"#1";
            },Materialized.with(Serdes.String(),Serdes.String()))
            .toStream()
            .filter((k,a)->a!=null && a.endsWith("#1"))
            .map((k,a)->KeyValue.pair(k.key(),al("GEO_HOP",k.key(),"countries in 10 min: "+a.replace("#1",""))));

        hi.merge(vel).merge(geo)
            .peek((k,v)->System.out.println("ALERT "+v))
            .to("fraud-alerts",Produced.with(Serdes.String(),Serdes.String()));
        return b.build();
    }

    static JsonNode rd(String s)
    {
        try
        {
            return om.readTree(s);
        }
        catch(Exception e)
        {
            return om.createObjectNode();
        }
    }
    static String al(String r, String c, String d)
    {
        ObjectNode a;
        a=om.createObjectNode();
        a.put("rule",r);
        a.put("cardId",c);

        a.put("detail",d);
        a.put("detectedAt",System.currentTimeMillis());
        return a.toString();
    }
}
