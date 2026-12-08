package gov.nasa.pds.registry.mgr.cmd.data;

import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import org.apache.commons.cli.CommandLine;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import gov.nasa.pds.registry.common.ConnectionFactory;
import gov.nasa.pds.registry.common.EstablishConnectionFactory;
import gov.nasa.pds.registry.common.ResponseException;
import gov.nasa.pds.registry.common.RestClient;
import gov.nasa.pds.registry.common.es.dao.ProductDao;
import gov.nasa.pds.registry.common.es.service.ProductService;
import gov.nasa.pds.registry.common.meta.Metadata;
import gov.nasa.pds.registry.common.util.ArchiveStatus;
import gov.nasa.pds.registry.common.util.CloseUtils;
import gov.nasa.pds.registry.common.util.LidVidUtils;
import gov.nasa.pds.registry.mgr.RegistryUpdateException;
import gov.nasa.pds.registry.mgr.cmd.CliCommand;


/**
 * A CLI command to set PDS label archive status in Elasticsearch registry index. Status can be
 * updated by LidVid or PackageId.
 * 
 * @author karpenko
 */
public class SetArchiveStatusCmd implements CliCommand {
  private static final Logger log = LogManager.getLogger(SetArchiveStatusCmd.class);
  private ArchiveStatus archiveStatusUtils = new ArchiveStatus();
  /**
   * Constructor
   */
  public SetArchiveStatusCmd() {
  }

    @Override
    public void run(CommandLine cmdLine) throws Exception
    {
      int iteration = 1;
        if(cmdLine.hasOption("help"))
        {
            printHelp();
            return;
        }

        String esUrl = CliCommand.getUsersRegistry(cmdLine);
        String authPath = cmdLine.getOptionValue("auth");
        
        String status = getStatus(cmdLine);

        String lidvid = cmdLine.getOptionValue("lidvid"), pid = cmdLine.getOptionValue("packageId");
        if(lidvid == null && pid == null) throw new IllegalArgumentException("Missing required parameter '-lidvid' or '-packageId");
        if (lidvid != null && pid != null) throw new IllegalArgumentException("Specify just one of '-lidvid' or '-packageId'");
        if (!LidVidUtils.isLidVid(lidvid)) throw new IllegalArgumentException("The LIDVID given does not appear to contain a version of the form ::M.N");
        RestClient client = null;
        
        try
        {
            // Call Elasticsearch
            ConnectionFactory conFact = EstablishConnectionFactory.from(esUrl, authPath);
            client = conFact.createRestClient();
            ProductDao dao = new ProductDao(client, conFact.getIndexName());
            ProductService srv = new ProductService(dao);
            
            if (pid == null) srv.updateArchiveStatus(lidvid, status);
            if (lidvid ==  null) {
              HashSet<String> total = new HashSet<String>();
              List<String> lidvids;
              do {
                lidvids = client.performRequest(client.createSearchRequest()
                    .setIndex(conFact.getIndexName())
                    .buildTermQueryWithoutTermQuery("_package_id", pid, Metadata.FLD_ARCHIVE_STATUS, status)
                    .setReturnedFields(Arrays.asList("lidvid"))).lidvids();
                int sizeBefore = total.size();
                total.addAll(lidvids);
                srv.updateArchiveStatus (lidvids, status);
                if (!lidvids.isEmpty() && total.size() == sizeBefore) {
                  if (iteration >= 10) {
                    throw new RegistryUpdateException("set-archive-status failed: " + lidvids.size()
                    + " document(s) could not be updated. Check server logs for errors (e.g. throttling).");
                  } else {
                    iteration++;
                    Thread.sleep(1000); // account for lack of refresh on serverless
                  }
                } else {
                  iteration = 1;
                }
              } while (lidvids.size() > 0);
              log.info("updated {} documents associated with package ID {}", total.size(), pid);
            }
        }
        catch(ResponseException ex)
        {
            throw new Exception(ex.extractErrorMessage());
        }
        finally
        {
            CloseUtils.close(client);
        }
    }


  /**
   * Get value of "-status" command-line parameter. Throw exception if invalid status is passed.
   * 
   * @param cmdLine
   * @return valid status value
   * @throws Exception Throw exception if invalid status is passed.
   */
  private String getStatus(CommandLine cmdLine) throws Exception {
    String tmp = cmdLine.getOptionValue("status");
    if (tmp == null) {
      throw new Exception("Missing required parameter '-status'");
    }

    String status = tmp.toLowerCase();
    this.archiveStatusUtils.validateStatusName(status);
    return status;
  }

  /**
   * Print help screen
   */
  public void printHelp() {
    System.out.println("Usage: registry-manager set-archive-status <options>");

    System.out.println();
    System.out.println("Set product archive status");
    System.out.println();
    System.out.println("Required parameters:");
    System.out.println("  -status <status>   One of the following values:");

    for (String name : this.archiveStatusUtils.statusNames) {
      System.out.println("     " + name);
    }

    System.out.println("  -lidvid <id>    Update archive status of a document with given LIDVID.");
    System.out.println("                  For a collection also update primary references from collection inventory.");
    System.out.println();
  }

}
