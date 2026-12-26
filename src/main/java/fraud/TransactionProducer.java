package fraud;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import java.util.Properties;
import java.util.Random;
import java.util.UUID;

public class TransactionProducer
{
    static String[] cards={"4111-0001","4111-0002","4111-0003","4111-0004","4111-0005"};
    static String[] cn={"IN","US","GB","AE","SG","RU","BR"};
    static String[] mer={"Amazon","Swiggy","Uber","Apple","Flipkart","ATM","Steam"};

    public static void main(String[] args) throws Exception
    {
        String bs,c;
        int n,r,i;
        Properties p;
        ObjectMapper om;
        Random rd;
        KafkaProducer<String,String> pr;
        bs="localhost:9092";
        if(args.length>0)
        {
            bs=args[0];
        }
        p=new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,bs);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,StringSerializer.class.getName());

        om=new ObjectMapper();
        rd=new Random();
        pr=new KafkaProducer<>(p);
        n=0;

        for(;;)
        {
            c=cards[rd.nextInt(5)];
            r=rd.nextInt(100);
            if(r<5)
            {
                for(i=0;i<6;i++)
                {
                    send(pr,om,c,100+rd.nextInt(400),"IN","ATM");
                    Thread.sleep(100);
                }
            }
            else if(r<10)
            {
                send(pr,om,c,10000+rd.nextInt(90000),"IN","Apple");
            }
            else if(r<15)
            {
                send(pr,om,c,500,"IN","Uber");
                Thread.sleep(300);
                send(pr,om,c,700,"BR","Steam");
            }
            else
            {
                send(pr,om,c,50+rd.nextInt(2000),"IN",mer[rd.nextInt(7)]);
            }
            n++;
            if(n%20==0)
            {
                System.out.println("sent "+n);
            }
            Thread.sleep(500);
        }
    }

    static void send(KafkaProducer<String, String> pr, ObjectMapper om, String c, double a, String co, String m) throws Exception
    {
        ObjectNode t;
        t=om.createObjectNode();
        t.put("txnId",UUID.randomUUID().toString());
        t.put("cardId",c);
        t.put("amount",a);

        t.put("country",co);
        t.put("merchant",m);
        t.put("timestamp",System.currentTimeMillis());
        pr.send(new ProducerRecord<>("transactions",c,om.writeValueAsString(t)));
    }
}
