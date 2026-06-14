package allseeingeye;

import java.util.Map;
import java.util.TreeMap;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.net.Socket;
import org.json.JSONObject;
import org.json.JSONArray;
import javax.net.ssl.SSLSocket;
import javax.net.SocketFactory;
import java.net.Proxy;
import java.net.InetSocketAddress;

import java.io.PrintStream;
import java.util.Scanner;
import java.util.Calendar;
import java.util.TimeZone;
import org.junit.Assert;
import java.text.DecimalFormat;
import java.util.TreeSet;
import java.util.Date;
import java.util.Calendar;

import java.io.IOException;
import org.apache.commons.codec.binary.Hex;
import org.bitcoinj.core.Block;
import org.bitcoinj.core.BitcoinSerializer;
import org.bitcoinj.params.MainNetParams;

public class ElectrumTracker extends Thread
{
  private EyeServer eye_server;
  private TreeMap<Integer, ElectrumTrackerThread> thread_map;
  private NotificationWeasel weasel;
  
  public static final int BLOCK_BEHIND_WARNING = 8;
  public static final long CLOSE_TIME_WARNING = 600L * 1000L;
  public static final long RENOTIFY_TIME = 6L * 3600L * 1000L; //6hrs
  public static final long KEEP_ALIVE_TIME = 300L * 1000L; //5 minutes

  public static final long UPTIME_RECALC_TIME = 5L * 60L* 1000L; //5 minutes

  private LRUCache<String, UtxoConsensusNode> utxo_cache;

  public ElectrumTracker(EyeServer eye_server)
  {
    this.eye_server = eye_server;

    weasel = new NotificationWeasel(eye_server);

    utxo_cache = new LRUCache<String, UtxoConsensusNode>(2000);

    thread_map = new TreeMap<Integer, ElectrumTrackerThread>();
  }

  public void run()
  {
    long last_uptime_check=0;
    while(true)
    {
      try
      {
        doServerListCheck();
        doServerExpireCheck();

        sleep(90000);
        doNotificationCheck();

        if (last_uptime_check + UPTIME_RECALC_TIME < System.currentTimeMillis())
        {
          doUptimeCheck();
          last_uptime_check = System.currentTimeMillis();
        }

        sendKeepAlives();


        ElasticReport.report("allseeingeye-tracker", 1.0);
      }
      catch(Throwable t)
      {
        t.printStackTrace();
      }

    }
  }

  private void doUptimeCheck()
    throws java.sql.SQLException
  {

    long now = getDBNow();
    DecimalFormat df = new DecimalFormat("0.0000");

    try (Connection conn = DB.openConnection("eye_db"))
    {
      PreparedStatement ps = conn.prepareStatement("select * from electrum_servers");
      ResultSet r = ps.executeQuery();

      while(r.next())
      {
        int id = r.getInt("id");
        TreeMap<Long, String> history = getStatusHistory(id);

        long tm = history.lastKey();
        double minutes = (now - tm) / 1000.0 / 60.0;
        double up_hour = getUptime(now, history, 3600L * 1000L);
        double up_day = getUptime(now, history, 86400L * 1000L);
        double up_month = getUptime(now, history, 30L * 86400L * 1000L);

        String uptime_string = df.format(up_hour) + " " + df.format(up_day) + " " + df.format(up_month);
        saveUptime(id, uptime_string);


      }
   
    }
    

  }

  private void saveUptime(int server_id, String uptime)
    throws java.sql.SQLException
  {
    try (Connection conn = DB.openConnection("eye_db"))
    {
      PreparedStatement ps = conn.prepareStatement("update electrum_status set uptime=? where id=?");
      ps.setString(1, uptime);
      ps.setInt(2, server_id);
      ps.execute();
      ps.close();

    }
  }

  private double getUptime(long now, TreeMap<Long, String> history, long back)
  {
    long start = now - back;
    String status = history.lowerEntry(start).getValue();

    long x = start;
    long uptime=0;
    long totaltime=now - start;

    for(Map.Entry<Long, String> me : history.subMap(start, true, now, true).entrySet())
    {
      long t = me.getKey();
      String s = me.getValue();
      if (status.equals("OK")) uptime += (t - x);
      x = t;
      status = s; 
    }

    if (status.equals("OK")) uptime += (now - x);

    return (double)uptime/ (double)totaltime;

  }

  private void doServerExpireCheck()
    throws java.sql.SQLException
  {

    Calendar limit = Calendar.getInstance();
    limit.add(Calendar.DAY_OF_YEAR, -7);


    try (Connection conn = DB.openConnection("eye_db"))
    {
      TreeSet<Integer> to_close=new TreeSet<>();
      
      {
        PreparedStatement ps = conn.prepareStatement("select electrum_servers.id as id,conn_time from electrum_servers, electrum_status where electrum_servers.id = electrum_status.id and conn_status ='closed'");
        ResultSet r = ps.executeQuery();

        while(r.next())
        {
          Date last_conn = r.getDate("conn_time");

          Calendar last_conn_cal = Calendar.getInstance();
          last_conn_cal.setTime(last_conn);

          if (last_conn_cal.before(limit))
          {
            to_close.add(r.getInt("id"));
          }


        }

        r.close();
        ps.close();
      }
      System.out.println("Severs to purge: " + to_close);

      for(int id : to_close)
      {
        PreparedStatement ps = conn.prepareStatement("delete from electrum_servers where id=?");
        ps.setInt(1, id);
        ps.execute();
        ps.close();

      }


    }
  }


  private void doServerListCheck()
    throws java.sql.SQLException
  {
    try (Connection conn = DB.openConnection("eye_db"))
    {
      {
        PreparedStatement ps = conn.prepareStatement("insert ignore into electrum_status (id) select id from electrum_servers");
        ps.execute();
        ps.close();
      }
      PreparedStatement ps = conn.prepareStatement("select * from electrum_servers");
      ResultSet r = ps.executeQuery();

      while(r.next())
      {
        int id = r.getInt("id");
        if (!thread_map.containsKey(id))
        {
          ElectrumTrackerThread tt = new ElectrumTrackerThread(id);
          tt.start();
          thread_map.put(id, tt);
        }

      }

      r.close();
      ps.close();


    }
  }

  private void sendKeepAlives()
  {
    for(ElectrumTrackerThread tt : thread_map.values())
    {
      try
      {
        tt.sendKeepAlive();
      }
      catch(Throwable t)
      {
        //System.out.println("Error on keep alive: " + t);
      }
    }   
  }


  private TreeMap<String, Integer> high_block_map=new TreeMap<>();

  private void doNotificationCheck()
    throws Exception
  {
    try (Connection conn = DB.openConnection("eye_db"))
    {
      PreparedStatement ps = conn.prepareStatement("select *,now() as now from electrum_servers,electrum_status where electrum_servers.id = electrum_status.id");
      ResultSet r = ps.executeQuery();

      while(r.next())
      {
        String last_state = r.getString("notify_status");
        String conn_state = r.getString("conn_status");
        String new_state = "UNKNOWN";
        long now = r.getTimestamp("now").getTime();
        String topic_arn = r.getString("topic");
        topic_arn = topic_arn.replace(" ","");

        String host = r.getString("host");
        int port = r.getInt("port");
        String proto = r.getString("proto");
        int server_id = r.getInt("id");
        String utxo = r.getString("utxo");
        String merkle = r.getString("merkle");
        long nonce = r.getLong("nonce");
        String chain = r.getString("chain");

        String hostdesc = host+":" + port + ":" + proto;

        long notify_time = 0;
        if (r.getTimestamp("notify_time") != null)
        {
          notify_time = r.getTimestamp("notify_time").getTime();
        }


        int height = r.getInt("height");


        if (conn_state.equals("open"))
        {
          int highest_block_seen = 0;
          if (high_block_map.containsKey(chain)) 
            highest_block_seen = high_block_map.get(chain);

          highest_block_seen = Math.max(highest_block_seen, height);
          high_block_map.put(chain, highest_block_seen);

          if (height + BLOCK_BEHIND_WARNING <= highest_block_seen)
          {
            new_state="BEHIND";
          }
          else
          {
            new_state = "OK";


            if ((merkle != null) && (utxo!=null) && (!utxo.equals("0000000000000000000000000000000000000000000000000000000000000000")))
            {
              String con = getUtxoConsensus(merkle, nonce, height);
              if (con != null)
              {
                if (!con.equals(utxo))
                {
                  new_state="UTXO_MISMATCH";
                }

              }
            }

          }

        }
        else
        {
          long conn_time = r.getTimestamp("conn_time").getTime();
          if (conn_time + CLOSE_TIME_WARNING < now)
          {
            new_state = "CLOSED";
          }

        }

        if (!new_state.equals("UNKNOWN"))
        {
          if ((last_state == null) || (!last_state.equals(new_state)))
          {
            String subject="Electrum server: " + hostdesc + " - " + new_state;
            StringBuilder body = new StringBuilder();
            body.append(subject);
            body.append('\n');
            body.append("Server block height: " + height);
            body.append('\n');
            body.append("Current block height: " + high_block_map.get(chain));
            
            weasel.doDirectPublish(topic_arn, subject, body.toString());
            saveNotificationStatus(new_state,server_id);
            
            

          }
          else
          {
            if ((!new_state.equals("OK")) && (notify_time + RENOTIFY_TIME < now))
            {
            String subject="Electrum server: " + hostdesc + " - " + new_state;
            StringBuilder body = new StringBuilder();
            body.append(subject);
            body.append('\n');
            body.append("Server block height: " + height);
            body.append('\n');
            body.append("Current block height: " + high_block_map.get(chain));
            
            weasel.doDirectPublish(topic_arn, subject, body.toString());
            saveNotificationStatus(new_state,server_id);
 
            }

          }


        }

        System.out.println(hostdesc + " - " + new_state);




      }

      r.close();
      ps.close();
    }
    
  }

  




  public class ElectrumTrackerThread extends Thread
  {
    private int server_id;
    private boolean run_thread=true;

    private long lastKeepAlive;
    private PrintStream out;

    public ElectrumTrackerThread(int id)
    {
      this.server_id = id;
      setName("TrackerThread:"+id);
      setDaemon(true);

      lastKeepAlive = System.currentTimeMillis();
    }

    public void sendKeepAlive() throws Exception
    {
      if (lastKeepAlive + KEEP_ALIVE_TIME < System.currentTimeMillis())
      if (out != null)
      {
         JSONObject obj = new JSONObject();
         obj.put("id", "ka-" + System.currentTimeMillis());
         obj.put("jsonrpc", "2.0");
         obj.put("method","server.donation_address");
         JSONArray arr = new JSONArray();
         obj.put("params", arr);
        
         synchronized(out)
         {
          out.println(obj.toString());
          out.flush();
         }
        
         lastKeepAlive = System.currentTimeMillis();
      }

    }


    public void run()
    {
      //System.out.println("Starting electrum tracker: " + server_id);
      while(run_thread)
      {
        try
        {
          sleep(10000);
          saveConnectionStatus("closed", server_id);
          doServerProbe();
          saveConnectionStatus("closed", server_id);

        }
        catch(Throwable t)
        {
          //System.out.println("Tracker thread: " + t);
        }

      }
    }

    private void doServerProbe()
      throws Exception
    {
      String host;
      int port;
      String proto;

      saveConnectionStatus("closed", server_id);

      try (Connection conn = DB.openConnection("eye_db"))
      {
        PreparedStatement ps = conn.prepareStatement("select * from electrum_servers where id=?");
        ps.setInt(1, server_id);
        ResultSet rs = ps.executeQuery();

        if (!rs.next())
        {
          run_thread=false;
          return;
        }
        host = rs.getString("host");
        port = rs.getInt("port");
        proto = rs.getString("proto");

        rs.close();
        ps.close();

      }

      Socket sock = null;
      if (host.equals("h.1209k.com"))
      {
        host="ogog.int.fireduck.com";
      }

      if (proto.equals("tcp"))
      {
        if (host.endsWith(".onion"))
        {
          //"dioq2yg3l5ptgpge.onion"
          Proxy p = new Proxy(Proxy.Type.SOCKS, new InetSocketAddress("localhost", 9050));
          sock = new Socket(p);
          sock.connect(new InetSocketAddress(host, port));
          
        }
        else
        {
          sock = new Socket(host, port);
        }
      }
      if (proto.equals("ssl"))
      {
        if (host.endsWith(".onion"))
        {
          throw new IOException("SSL with onion not supported");
        }
        SocketFactory sock_factory = new TrustEraser().getFactory();
        SSLSocket ssl_sock = (SSLSocket)sock_factory.createSocket(host, port);
        ssl_sock.startHandshake();
        sock = ssl_sock;
      }
      sock.setSoTimeout( (int) (KEEP_ALIVE_TIME * 2));

      out = new PrintStream(sock.getOutputStream());
      Scanner in = new Scanner(sock.getInputStream());

      {
        JSONObject obj = new JSONObject();
        obj.put("id", 0);
        obj.put("jsonrpc", "2.0");
        obj.put("method","server.version");
        JSONArray arr = new JSONArray();
        arr.put("all_seeing_eye");
        JSONArray arr2 = new JSONArray();
        arr2.put("0.10");
        arr2.put("1.4");
        arr.put(arr2);
        obj.put("params", arr);

        synchronized(out)
        {
          out.println(obj.toString());
          out.flush();
        }

        String line = in.nextLine();
        JSONObject msg = new JSONObject(line);
        String verStr = msg.optString("result");
        JSONArray verArray = msg.optJSONArray("result");
        String ver = null;
        String server_ver = null;
        String proto_ver = null;
        if (verArray != null)
        {
          ver = verArray.toString();
          server_ver = verArray.getString(0);
          proto_ver = verArray.getString(1);
        }
        else if (verStr != null)
        {
          ver = verStr;
          server_ver = ver;
        }
        if ((msg.has("jelectrum")) && (verArray == null))
        {
          ver = verStr + "/j/" + msg.getString("jelectrum"); 
        }

        saveVersion(server_ver, proto_ver, server_id);
      }

      saveConnectionStatus("open", server_id);
      {
        JSONObject obj = new JSONObject();
        obj.put("id", "block");
        obj.put("jsonrpc", "2.0");
        obj.put("method","blockchain.headers.subscribe");
        out.println(obj.toString());
        out.flush();
      }


      while(true)
      {
        String line = in.nextLine();
        //System.out.println("Line: " + line);

        JSONObject msg = new JSONObject(line);
        JSONObject block = null;
        if (msg.has("method") && (msg.getString("method").equals("blockchain.headers.subscribe")))
        {
          block = msg.getJSONArray("params").getJSONObject(0);
        }
        if (msg.has("id") && (msg.optString("id").equals("block")))
        {
          block = msg.getJSONObject("result");
        }

        if (block != null)
        {
          saveBlockInfo(block, server_id);
        }
      }

    }

  }

  private void saveUtxoVote(String merkle, long nonce, int height, String hash)
  {
    if (hash.equals("0000000000000000000000000000000000000000000000000000000000000000")) return;

    String key = merkle+"," + height + "," + nonce;
    synchronized(utxo_cache)
    {
      if (!utxo_cache.containsKey(key))
      {
        utxo_cache.put(key, new UtxoConsensusNode());
      }
      utxo_cache.get(key).addVote(hash);

    }

  }

  private String getUtxoConsensus(String merkle, long nonce, int height)
  {
    String key = merkle+"," + height + "," + nonce;
    synchronized(utxo_cache)
    {
      UtxoConsensusNode n = utxo_cache.get(key);
      if (n == null) return null;
      return n.getConsensus();
    }
  }

  private void saveNotificationStatus(String status, int server_id)
    throws Exception
  {
    try (Connection conn = DB.openConnection("eye_db"))
    {
      PreparedStatement ps = conn.prepareStatement("update electrum_status set notify_status=?, notify_time=now() where id = ?");
      ps.setString(1, status);
      ps.setInt(2, server_id);
      ps.execute();
      ps.close();

      ps = conn.prepareStatement("insert into electrum_history (server_id, time, status) values (?, now(), ?)");
      ps.setInt(1, server_id);
      ps.setString(2, status);
      ps.execute();
      ps.close();

    }

  }

  private void saveConnectionStatus(String status, int server_id)
    throws Exception
  {
    try (Connection conn = DB.openConnection("eye_db"))
    {
      PreparedStatement ps = conn.prepareStatement("update electrum_status set conn_status=?, conn_time=now() where id = ? and (conn_status <> ?) or (conn_status is null)");
      ps.setString(1, status);
      ps.setInt(2, server_id);
      ps.setString(3, status);
      ps.execute();
      ps.close();

    }

  }
  private void saveVersion(String server_ver, String proto_ver, int server_id)
    throws Exception
  {
    try (Connection conn = DB.openConnection("eye_db"))
    {
      PreparedStatement ps = conn.prepareStatement("update electrum_status set version=?, proto_ver=? where id = ?");
      ps.setString(1, server_ver);
      ps.setString(2, proto_ver);
      ps.setInt(3, server_id);
      ps.execute();
      ps.close();

    }

  }

 
  private void saveBlockInfo(JSONObject block_info, int server_id)
    throws Exception
  {
    String utxo = "0000000000000000000000000000000000000000000000000000000000000000";
    if (block_info.has("utxo_root"))
    {
      utxo = block_info.getString("utxo_root");
      saveUtxoVote(
        block_info.getString("merkle_root"),
        block_info.getLong("nonce"),
        block_info.getInt("block_height"), 
        block_info.getString("utxo_root"));
    }

    int height =0;
    String merkle_root = null;
    long nonce = 0;
    if (block_info.has("block_height"))
    {
      height = block_info.getInt("block_height");
      merkle_root = block_info.getString("merkle_root");
      nonce = block_info.getLong("nonce");
    }
    if (block_info.has("height"))
    {
      height = block_info.getInt("height");
      String hex = block_info.getString("hex");
      Hex h = new Hex();
      try
      {
      Block blk = new BitcoinSerializer(MainNetParams.get(), false).makeBlock(h.decode(hex.getBytes()));

      merkle_root = blk.getMerkleRoot().toString();
      nonce = blk.getNonce();
      }
      catch(Throwable t){}

    }

    try (Connection conn = DB.openConnection("eye_db"))
    {
      {
        PreparedStatement ps = conn.prepareStatement("update electrum_status set blocktime=now(), height=? where id = ? and height < ?");
        ps.setInt(1, height);
        ps.setInt(2, server_id);
        ps.setInt(3, height);
        ps.execute();
        ps.close();
      }
      if (merkle_root != null)
      {
        PreparedStatement ps = conn.prepareStatement("update electrum_status set utxo=?, height=?, merkle=?, nonce=? where id=?");
        ps.setString(1, utxo);
        ps.setInt(2, height);
        ps.setString(3, merkle_root);
        ps.setLong(4, nonce);
        ps.setInt(5, server_id);
        ps.execute();
        ps.close();

      }

    }

  }

  private TreeMap<Long, String> getStatusHistory(int server_id)
    throws java.sql.SQLException
  {

    Calendar cal = Calendar.getInstance(TimeZone.getTimeZone("Greenwich"));
    Assert.assertEquals(0,cal.getTimeZone().getRawOffset());
    TreeMap<Long, String> map = new TreeMap<>();
    try (Connection conn = DB.openConnection("eye_db"))
    {
      PreparedStatement ps = conn.prepareStatement("select * from electrum_history where server_id=? order by time");
      ps.setInt(1,server_id);
      ResultSet rs = ps.executeQuery();

      while(rs.next())
      {
        long time = rs.getTimestamp("time", cal).getTime();
        String status = rs.getString("status");
        map.put(time, status);
        
      }


      rs.close();
      ps.close();
    }
    //if (map.size() == 0)
    //{
      map.put(0L, "CLOSED");
    //}
    //else
    //{
    //  map.put(0L, map.firstEntry().getValue());
    //}
    return map;

  }
  private long getDBNow()
    throws java.sql.SQLException
  {
    Calendar cal = Calendar.getInstance(TimeZone.getTimeZone("Greenwich"));
    try (Connection conn = DB.openConnection("eye_db"))
    {
      PreparedStatement ps = conn.prepareStatement("select now() as time");
      ResultSet rs = ps.executeQuery();
      rs.next();

      return rs.getTimestamp("time", cal).getTime();


    }

  }



  public class UtxoConsensusNode
  {
    private TreeMap<String, Integer> values;

    public UtxoConsensusNode()
    {
      values = new TreeMap<String, Integer>();
    }

    public synchronized void addVote(String hash)
    {
      if (!values.containsKey(hash))
      {
        values.put(hash, 0);
      }
      values.put(hash, values.get(hash) + 1);

    }

    public synchronized String getConsensus()
    {
      int total_votes=0;
      String top_hash=null;
      int top_votes=0;
      for(Map.Entry<String, Integer> me : values.entrySet())
      {
        int v = me.getValue();
        String h = me.getKey();

        total_votes+=v;
        if (v > top_votes)
        {
          top_hash = h;
          top_votes = v;
        }

      }

      //If there are less than eight, no consensus
      if (top_votes < 7) return null;
      
      //If the top isn't at least half the votes, no consensus
      if ((top_votes * 2) <= total_votes) return null;

      return top_hash;

    }
  }



}
