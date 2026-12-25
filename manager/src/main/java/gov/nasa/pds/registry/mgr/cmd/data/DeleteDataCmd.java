package gov.nasa.pds.registry.mgr.cmd.data;


import org.apache.commons.cli.CommandLine;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import gov.nasa.pds.registry.common.ConnectionFactory;
import gov.nasa.pds.registry.common.EstablishConnectionFactory;
import gov.nasa.pds.registry.common.Request;
import gov.nasa.pds.registry.common.ResponseException;
import gov.nasa.pds.registry.common.RestClient;
import gov.nasa.pds.registry.mgr.cmd.CliCommand;


/**
 * A CLI command to delete records from registry index in Elasticsearch.
 * Select records by LIDVID or package ID.
 * 
 * @author karpenko
 */
public class DeleteDataCmd implements CliCommand
{
    private static final Logger log = LogManager.getLogger(DeleteDataCmd.class);
    private static final String LIDVID_OPTION = "lidvid";

    /**
     * Constructor
     */
    public DeleteDataCmd()
    {
    }

    
    @Override
    public void run(CommandLine cmdLine) throws Exception
    {
        validateOptions(cmdLine);
        if(cmdLine.hasOption("help"))
        {
            printHelp();
            return;
        }

        String esUrl = CliCommand.getUsersRegistry(cmdLine);
        String authPath = cmdLine.getOptionValue("auth");


        log.info("Elasticsearch URL: {}", esUrl);

        ConnectionFactory conFact = EstablishConnectionFactory.from(esUrl, authPath);
        String refIndex = conFact.getIndexName() + "-refs";
        String regIndex = conFact.getIndexName();
        try (RestClient client = conFact.createRestClient()) {
          long refIter = 0, regIter = 0;
          long refTotal = 0, regTotal = 0;
          do {
            Thread.sleep(1000); // account for lack of refresh on serverless
            Request.DeleteByQuery regQuery = client.createDeleteByQuery().setIndex(regIndex),
                refQuery = client.createDeleteByQuery().setIndex(refIndex);
            buildEsQuery(cmdLine, regQuery, refQuery);
            // Delete from registry index
            regIter = client.performRequest(regQuery);
            regTotal += regIter;
            // Delete from product references index
            refIter = client.performRequest(refQuery);
            refTotal += refIter;
          } while ((refIter + regIter) > 0);
          deleteByQuery (regIndex, regTotal);
          deleteByQuery (refIndex, refTotal);
        }
        catch(ResponseException ex)
        {
            throw ex;
        }
    }


    /**
     * Validate the delete-data selectors before checking the registry version or opening a client.
     * @param cmdLine parsed command line parameters
     * @throws IllegalArgumentException if the delete-data selectors are invalid
     */
    public static void validateOptions(CommandLine cmdLine)
    {
        for(String option : new String[] {"lid", "all"})
        {
            if(cmdLine.hasOption(option))
            {
                throw new IllegalArgumentException("Unrecognized option: -" + option);
            }
        }

        boolean byLidVid = cmdLine.hasOption(LIDVID_OPTION);
        boolean byPackageId = cmdLine.hasOption("packageId");
        if(byLidVid && byPackageId)
        {
            throw new IllegalArgumentException("Only one of the following options may be used: -lidvid, -packageId");
        }
        if(!byLidVid && !byPackageId && !cmdLine.hasOption("help"))
        {
            throw new IllegalArgumentException("One of the following options is required: -lidvid, -packageId");
        }
    }

    private void deleteByQuery(String indexName, long numDeleted)
    {
        log.info("Deleted {} document(s) from {} index", numDeleted, indexName);
    }

    /**
     * Build the registry and product reference queries for the selected LIDVID or package ID.
     * @param cmdLine parsed command line parameters
     * @param regQuery registry delete query
     * @param refsQuery product reference delete query
     * @throws IllegalArgumentException when neither -lidvid nor -packageId options are provided
     */
    private void buildEsQuery(CommandLine cmdLine, Request.DeleteByQuery regQuery, Request.DeleteByQuery refsQuery)
    {
        String id = cmdLine.getOptionValue(LIDVID_OPTION);
        if(id != null)
        {
            regQuery.createFilterQuery("lidvid", id);
            refsQuery.createFilterQuery("collection_lidvid", id);
            return;
        }

        id = cmdLine.getOptionValue("packageId");
        if(id != null)
        {
            regQuery.createFilterQuery("_package_id", id);
            refsQuery.createFilterQuery("_package_id", id);

            return;
        }
        throw new IllegalArgumentException("One of the following options is required: -lidvid, -packageId");
    }
    
    
    public void printHelp()
    {
        System.out.println("Usage: registry-manager delete-data <options>");

        System.out.println();
        System.out.println("Delete data from registry index");
        System.out.println();
        System.out.println("Required parameters, one of:");
        System.out.println("  -lidvid <id>      Delete data by lidvid");
        System.out.println("  -packageId <id>   Delete data by package id");
        System.out.println();
    }

}
