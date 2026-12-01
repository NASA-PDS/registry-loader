package gov.nasa.pds.registry.common.es.dao;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.google.gson.JsonParser;

import gov.nasa.pds.registry.common.ConnectionFactory;
import gov.nasa.pds.registry.common.Request;
import gov.nasa.pds.registry.common.Response;
import gov.nasa.pds.registry.common.util.Backoff;
import gov.nasa.pds.registry.common.util.CloseUtils;
import gov.nasa.pds.registry.common.util.log.LogLevels;


/**
 * Loads data from an NJSON (new-line-delimited JSON) file into Elasticsearch.
 * NJSON file has 2 lines per record: 1 - primary key, 2 - data record.
 * This is the standard file format used by Elasticsearch bulk load API.
 * Data are loaded in batches.
 *
 * @author karpenko
 */
public class DataLoader
{
  final private int SIZE_THRESHOLD = 30*1024*1024; // 30 MB
  private static final int MAX_RETRY = 75;
    private int defaultRequestRetries = 5;
    private int printProgressSize = 500;
    private int batchSize = 100;
    private int totalRecords;
  // When true, 409 Conflict on "create" is treated as success (document already exists).
  // Safe for idempotent LDD loads; leave false for product ingestion where duplicates are errors.
  private boolean ignoreConflicts = false;
  // Delay between retries of transient failures (OCU capacity, throttling, I/O errors):
  // 10s, 20s, 40s, ... capped at 5 minutes, with up to 25% random jitter.
  private Backoff retryBackoff = new Backoff(10_000L, 300_000L, 0.25);

    private static final Logger log = LogManager.getLogger(DataLoader.class);
    private final ConnectionFactory conFactory;


    /**
     * Constructor
     * @param esUrl Elasticsearch URL, e.g., "app:/connections/direct/localhost.xml"
     * @param indexName Elasticsearch index name
     * @param authConfigFile Elasticsearch authentication configuration file
     * (see Registry Manager documentation for more info)
     * @throws Exception an exception
     */
    public DataLoader(ConnectionFactory conFactory) throws Exception
    {
        this.conFactory = conFactory;
    }


  /**
   * When set to true, 409 Conflict responses on "create" operations are treated as success.
   * Use for idempotent loads (e.g. LDD ingestion) where a pre-existing document is acceptable.
   * Default is false; keep false for product ingestion.
   */
  public void setIgnoreConflicts(boolean ignoreConflicts) {
    this.ignoreConflicts = ignoreConflicts;
  }


  /**
   * Set the delay policy used between retries of transient failures such as
   * "maximum OCU capacity reached", throttling and I/O errors.
   */
  public void setRetryBackoff(Backoff retryBackoff) {
    if (retryBackoff == null) throw new IllegalArgumentException("Retry backoff should not be null");
    this.retryBackoff = retryBackoff;
  }


    /**
     * Set data batch size
     * @param size batch size
     */
    public void setBatchSize(int size)
    {
        if(size <= 0) throw new IllegalArgumentException("Batch size should be > 0");
        this.batchSize = size;
    }


    /**
     * Load data from an NJSON (new-line-delimited JSON) file into Elasticsearch.
     * @param file NJSON (new-line-delimited JSON) file to load
     * @throws Exception an exception
     */
    public void loadFile(File file) throws Exception
    {
        log.info("Loading ES data file: {}", file.getAbsolutePath());

        BufferedReader rd = new BufferedReader(new FileReader(file));
        loadData(rd);
    }


    /**
     * Load data from a zipped NJSON (new-line-delimited JSON) file into Elasticsearch.
     * @param zipFile Zip file with an NJSON data file.
     * @param fileName NJSON data file name in the Zip file.
     * @throws Exception an exception
     */
    public void loadZippedFile(File zipFile, String fileName) throws Exception
    {
        log.info("Loading ES data file: {}:{}", zipFile.getAbsolutePath(), fileName);

        ZipFile zip = new ZipFile(zipFile);

        try
        {
            ZipEntry ze = zip.getEntry(fileName);
            if(ze == null)
            {
                throw new Exception("Could not find " + fileName +  " in " + zipFile.getAbsolutePath());
            }

            BufferedReader rd = new BufferedReader(new InputStreamReader(zip.getInputStream(ze)));
            loadData(rd);
        }
        finally
        {
            CloseUtils.close(zip);
        }
    }


    /**
     * Load NJSON data from a reader.
     * @param rd reader
     * @throws Exception an exception
     */
    private void loadData(BufferedReader rd) throws Exception
    {
        totalRecords = 0;

        try
        {
            String firstLine = rd.readLine();
            // File is empty
            if(firstLine == null || firstLine.isEmpty()) return;

            while((firstLine = loadBatch(rd, firstLine)) != null)
            {
                if(totalRecords % printProgressSize == 0)
                {
                    log.info("Loaded {} document(s)", totalRecords);
                }
            }

            log.info("Loaded " + totalRecords + " document(s)");
        }
        finally
        {
            CloseUtils.close(rd);
        }
    }


    private String loadBatch(BufferedReader fileReader, String firstLine) throws Exception {
        return loadBatch(fileReader, firstLine, defaultRequestRetries);
    }

    /**
     * Load next batch of NJSON (new-line-delimited JSON) data.
     * @param fileReader Reader object with NJSON data.
     * @param firstLine NJSON file has 2 lines per record: 1 - primary key, 2 - data record.
     * This is the primary key line.
     * @param retries number of times to retry the request if an exception is thrown.
     * @return First line of 2-line NJSON record (line 1: primary key, line 2: data)
     * @throws Exception an exception
     */
    private String loadBatch(BufferedReader fileReader, String firstLine, int retries) throws Exception
    {
      ArrayList<String> statements = new ArrayList<String>();
        try
        {
            // First record
            String line1 = firstLine;
            String line2 = fileReader.readLine();
            if(line2 == null) throw new Exception("Premature end of file");
            statements.add(line1);
            statements.add(line2);

            int numRecords = 1;
            while(numRecords < batchSize)
            {
                line1 = fileReader.readLine();
                if(line1 == null) break;
                line2 = fileReader.readLine();
                if(line2 == null) throw new Exception("Premature end of file");
                statements.add(line1);
                statements.add(line2);
                numRecords++;
            }

            if(numRecords == batchSize)
            {
                // Let's find out if there are more records
                line1 = fileReader.readLine();
                if(line1 != null && line1.isEmpty()) line1 = null;
            }
            int uploaded = this.loadBatch(statements);
            totalRecords += uploaded;
            
            if (uploaded != numRecords) {
              // When ignoreConflicts=true, 409s are not counted as errors so uploaded==numRecords
              // and this branch is not reached.  When ignoreConflicts=false (default, product
              // ingestion), 409s ARE counted as failures, so a shortfall here means real write
              // failures that should be investigated.
              throw new Exception(
                  "Failed to upload " + (numRecords - uploaded) + "/" + numRecords + " documents to index '"
                      + conFactory.getIndexName() + "'. Check ERROR lines above for per-document reasons.");
            }
            return line1;
        }
        catch(UnknownHostException ex)
        {
            throw new Exception("Unknown host " + conFactory.getHostName());
        }
    }


    /**
     * Load data into Elasticsearch
     * @param data NJSON data. (2 lines per record)
     * @param errorLidvids output parameter. If not null, add failed LIDVIDs to this set.
     * @return Number of loaded documents
     * @throws Exception an exception
     */
    public int loadBatch(List<String> data, Set<String> errorLidvids, Set<String> matchedIds) throws Exception
    {
        return loadBatch(data, errorLidvids, matchedIds, defaultRequestRetries);
    }

    /**
     * Load data into Elasticsearch
     * @param data NJSON data. (2 lines per record)
     * @param errorLidvids output parameter. If not null, add failed LIDVIDs to this set.
     * @param retries number of times to retry the request if an exception is thrown.
     * @return Number of loaded documents
     * @throws Exception an exception
     */
    public int loadBatch(List<String> data, Set<String> errorLidvids, Set<String> matchedIds, int retries) throws Exception
    {
        return loadBatch(data, errorLidvids, matchedIds, retries, 0);
    }

    /**
     * Load data, retrying on I/O errors. The delay grows with the number of retries already made,
     * so every retry budget starts at the base delay and doubles per retry.
     * @param attempt number of retries already made (0 for the first request)
     */
    private int loadBatch(List<String> data, Set<String> errorLidvids, Set<String> matchedIds, int retries, int attempt) throws Exception
    {
        if(data == null || data.isEmpty()) return 0;
        if(data.size() % 2 != 0) throw new Exception("Data list size should be an even number.");

        try
        {
          int loadedCount = 0;
          int queued = 0;
          int queuedRecords = 0; // records in the current queue (data has two lines per record)
          LinkedHashMap<String,String> queue = new LinkedHashMap<String,String>();
          for (int index = 0 ; index < data.size() ; index++) {
            queued += data.get(index).length() + data.get(index+1).length();
            queue.put(data.get(index), data.get(++index));
            queuedRecords++;
            if (queued > SIZE_THRESHOLD) {
              // Only this queue's records count: its size minus its own failures
              loadedCount += queuedRecords - emptyQueue(queue, errorLidvids, matchedIds);
              queued = 0;
              queuedRecords = 0;
            }
          }
          if (queued > 0) {
            loadedCount += queuedRecords - emptyQueue(queue, errorLidvids, matchedIds);
          }
          return loadedCount;
        }
        catch(UnknownHostException ex)
        {
            throw new Exception("Unknown host " + conFactory.getHostName());
        }
        catch(IOException ex)
        {
            if (retries > 0) {
                long delay = retryBackoff.delayMillis(attempt);
                log.warn("DataLoader.loadBatch() request failed ({} retries remaining), retrying in {} ms due to",
                    retries, delay, ex);
                if (!Backoff.pause(delay)) throw ex;
                return loadBatch(data, errorLidvids, matchedIds, retries - 1, attempt + 1);
            }
            throw ex;
        }
    }

    private int emptyQueue (LinkedHashMap<String,String> todo, Set<String> errorLidvids, Set<String> matchedIds) throws Exception {
      int failed = 0;
      int retry = 0;
      while (!todo.isEmpty() && retry < MAX_RETRY) {
        Request.Bulk bulk = this.conFactory.createRestClient().createBulkRequest().setRefresh(Request.Bulk.Refresh.WaitFor).setIndex(this.conFactory.getIndexName());
        for (Map.Entry<String, String> item : todo.entrySet()) {
          bulk.add(item.getKey(), item.getValue());
        }
        Response.Bulk response = this.conFactory.createRestClient().performRequest(bulk);
        failed += processErrors (response, errorLidvids, matchedIds, todo, retry);
        retry++;

        if (!todo.isEmpty() && retry < MAX_RETRY) {
          long delay = retryBackoff.delayMillis(retry - 1);
          log.warn("{} document(s) rejected by a transient error, retrying in {} ms (attempt {}/{})",
              todo.size(), delay, retry, MAX_RETRY);
          if (!Backoff.pause(delay)) break;
        }
      }
      // Anything still queued never succeeded: record it as failed rather than dropping it silently.
      if (!todo.isEmpty()) failed += failRemaining(todo, errorLidvids, retry);
      return failed;
    }

    private int failRemaining(LinkedHashMap<String,String> todo, Set<String> errorLidvids, int attempts) {
      int numErrors = 0;
      for (String key : todo.keySet()) {
        String id = idFromKey(key);
        String sanitizedLidvid = id.replace('\r', ' ').replace('\n', ' '); // protect vs log spoofing
        log.error("LIDVID = {}, Message = gave up after {} attempt(s), transient error persisted",
            sanitizedLidvid, attempts);
        log.log(LogLevels.LABEL_FAILURE, sanitizedLidvid);
        if (errorLidvids != null) errorLidvids.add(id);
        numErrors++;
      }
      todo.clear();
      return numErrors;
    }

    // Inverse of asKey(): '{"create":{"_id":"<id>"}}' -> '<id>'
    private String idFromKey(String key) {
      try {
        JsonObject action = JsonParser.parseString(key).getAsJsonObject().entrySet().iterator().next().getValue().getAsJsonObject();
        JsonElement id = action.get("_id");
        return id == null ? key : id.getAsString();
      } catch (JsonParseException | IllegalStateException | NoSuchElementException e) {
        return key;
      }
    }

    private static boolean isTransient(String message) {
      return message != null && (message.contains("[throttled]") || message.contains("[maximum OCU capacity reached]"));
    }

    /**
     * Load data into Elasticsearch
     * @param data data NJSON data. (2 lines per record)
     * @return Number of loaded documents
     * @throws Exception an exception
     */
    public int loadBatch(List<String> data) throws Exception
    {
        return loadBatch(data, null, null);
    }

    private String asKey(Response.Bulk.Item item) {
      return "{\"" + item.operation()+"\":{\"_id\":\"" + item.id()+ "\"}}";
    }
    private int processErrors(Response.Bulk resp, Set<String> errorLidvids, Set<String> matchedIds, LinkedHashMap<String,String> todo, int retry) {
      int numErrors = 0;

      if (resp.errors()) {
        for (Response.Bulk.Item item : resp.items()) {
          String sanitizedLidvid = item.id().replace('\r', ' ').replace('\n', ' ');  // protect vs log spoofing see code-scanning alert #37
          if (item.error()) {
            if (item.operation().equals("create") && item.status() == 409) {
              log.log(LogLevels.LABEL_MATCHED, sanitizedLidvid);
              todo.remove(asKey(item));
              if (ignoreConflicts) {
                log.debug("Document '{}' already exists in '{}', skipping (create 409).",
                    item.id(), conFactory.getIndexName());
              } else {
                numErrors++;
              }
            } else {
              String message = item.reason();
              String sanitizedMessage = message.replace('\r', ' ').replace('\n', ' '); // protect vs log spoofing
              
              if (isTransient(message) && retry < MAX_RETRY) continue; // stays in todo; retried with backoff by emptyQueue
              
              log.error("LIDVID = {}, Message = {}", sanitizedLidvid, sanitizedMessage);
              numErrors++;
              todo.remove(asKey(item));
              log.log(LogLevels.LABEL_FAILURE, sanitizedLidvid);
              if(errorLidvids != null) errorLidvids.add(item.id());            
            }
          } else {
            todo.remove(asKey(item));
            log.log(LogLevels.LABEL_SUCCESS, sanitizedLidvid);
          }
        }
      } else {
        todo.clear();
      }
      return numErrors;
    }
}
