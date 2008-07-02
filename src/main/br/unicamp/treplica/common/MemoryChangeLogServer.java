package br.unicamp.treplica.common;

import java.lang.Thread;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.util.Iterator;
import java.util.HashMap;
import java.util.ArrayList;

import java.net.ServerSocket;
import java.net.Socket;

import br.unicamp.treplica.TreplicaException;
import br.unicamp.treplica.TreplicaIOException;
import br.unicamp.treplica.common.ServerAction;
import br.unicamp.treplica.common.LogEntry;
import br.unicamp.treplica.ProcessId;


public class MemoryChangeLogServer extends Thread {
	
	private static int DEFAULT_TCP_PORT = 6667;
    private ServerSocket logServer;
    
    private HashMap<ProcessId, ArrayList<LogEntry>> objectStore;
        
    public static void main(String[] args) throws IOException {
    	
    	int serverPort;
    	
		if (args.length != 1) {
			System.out.println("Usage: MemoryChangeLogServer [serverPort]");
			System.out.println("Usage: serverPort not specified,");
			System.out.println("Usage: using default.");
			serverPort = DEFAULT_TCP_PORT;
		} else {
			serverPort = Integer.parseInt(args[0]);
			System.out.println("Server IP entered: " + args[0]);
		}
		
    	try {
		new MemoryChangeLogServer(serverPort);
    	} catch (TreplicaIOException e) {
    		throw new IOException(e);
    	}
	}

    MemoryChangeLogServer(int serverPort) throws TreplicaIOException {
    	System.out.println("Treplica Main-Memory Store");
    	System.out.println("--------------------------");
    	System.out.println();

    	try {
    		logServer = new ServerSocket(serverPort);
    		System.out.println("Listening on port: " + serverPort);
    	} catch (IOException e) {
    		throw new TreplicaIOException(e);
    	}
    	this.start();
    }
    
    public void run() {
    	while (true) {
    		try {
    		
    		Socket logClient  = logServer.accept();
    		System.out.println("Connection accepted [client: " + logClient.getInetAddress() + " ].");
    		
    		// Spawns a thread per request accepted
    		Thread persistor = new Thread(new Persistor(logClient, objectStore));
    		persistor.start();

    		} catch (IOException e) {
    		    System.out.println("Method run of MemoryChangeLogServer");
    		}
    	}
    }
    
       private class Persistor implements Runnable {
    	   
    	   private HashMap<ProcessId, ArrayList<LogEntry>> objectStore; 
    	   private ArrayList<LogEntry> logStore;
    	   private LogEntry logEntry;

    	   private Socket logClient;
    	   private ObjectInputStream logInStream = null;
           private ObjectOutputStream logOutStream = null;
           
           private long nextCheckpoint;
           private long nextChangeBlock;
           
           private ServerAction command;
           private ProcessId processId;

           public Persistor() {}

           public Persistor(Socket logClient, HashMap<ProcessId, ArrayList<LogEntry>> objectStore) {
       	 
        	   this.objectStore = objectStore;
        	   this.logClient = logClient;
        	   
        	   try {

    	       /* Acquire streams from persistorClient (Socket) */
    	       logInStream = new ObjectInputStream(logClient.getInputStream());
    	       logOutStream = new ObjectOutputStream(logClient.getOutputStream());

    	   } catch (Exception se) {
    		   System.out.println(se.getMessage());
    	   }
    	    
           }
      

       public void run() {
    	   
    	   while (true) {
    		   
    		   try {
    		   command = (ServerAction) logInStream.readObject();
    		   processId = (ProcessId) logInStream.readObject();
    		   } catch (IOException e) {
    			   System.out.println(e.getMessage());
    		   } catch (ClassNotFoundException e1) {
    			   System.out.println(e1.getMessage());
    		   }
    		   
    		   switch (command) {
    		   
    		   case INIT: {
    			   
    			   try {
    			   logOutStream.writeObject(processId);
    			   } catch (IOException e) {
    				  System.out.println(e.getMessage());
    			   }
    			   
    			   if (objectStore.containsKey(processId))
    			   {
    				   // Normal processing.
    				   logStore = objectStore.get(processId);
    				   nextCheckpoint = 1;
    				   nextChangeBlock = 0;
    				   			   
    			   }
    			   else
    			   {
    				   // Exceptional processing.
    				   // FIXME: Recovery should be treated here!
    				   // ***** IMPORTANT *****
    				   nextCheckpoint = -1;
    				   nextChangeBlock = 0;
    				   logEntry = new LogEntry();        	    		   
    				   logEntry.writeCheckpoint(nextCheckpoint - 1, null);        	    		   
    				   
    				   logStore = new ArrayList<LogEntry>();
    				   logStore.add(logEntry);
    				   
    				   objectStore.put(processId, logStore);
    			   }
    			   
    			   break;
    		   }
    		   
    		   case WRITE_CHANGE:
    		   {
    			   Serializable change = null;
    			   
    			   try {
    			   nextChangeBlock = logInStream.readLong();
    			   change = (Serializable) logInStream.readObject();
        		   } catch (IOException e) {
        			   System.out.println(e.getMessage());
        		   } catch (ClassNotFoundException e1) {
        			   System.out.println(e1.getMessage());
        		   }

    			   logEntry.writeChange(nextChangeBlock, change);
    			   
    			   try {
    			   logOutStream.writeObject(nextChangeBlock);
    			   logOutStream.flush();          	
    			   } catch (IOException e) {
    				   System.out.println(e.getMessage());
    			   }
    			   
    			   break;
    		   }
    		   
    		   case WRITE_CHECKPOINT:
    		   {
    			   long checkNextCheckpoint = -1;
    			   Serializable checkpoint = null;
    			   
    			   try {
    			   checkNextCheckpoint = logInStream.readLong();
    			   } catch (IOException e) {
    				   System.out.println(e.getMessage());
    			   }
    			   // FIXME: Must signal to client
    			   // Have to implement more cross checks like this.
    			   if (nextCheckpoint != checkNextCheckpoint) {
    				   System.out.println("MemoryChangeLogServer: inconsistent nextCheckpoint.");
    			   }
    			   
    			   try {
    				  checkpoint = (Serializable) logInStream.readObject(); 
    			   } catch (IOException e) {
    				   System.out.println(e.getMessage());
    			   } catch (ClassNotFoundException e1) {
    				   System.out.println(e1.getMessage());
    			   }
    			   
    			   logEntry.writeCheckpoint(nextCheckpoint, checkpoint);
    			   
    			   nextCheckpoint++;
    			   nextChangeBlock = 0;
    			  
    		   }
    		   
    		   case LOAD_LAST_CHECKPOINT: {
    			   
    			   Serializable checkpoint = null;
    			   long lastCheckpointSequence = -1;
    			   
    			   for (Iterator<LogEntry> i = logStore.iterator(); i.hasNext(); ) {
    				   logEntry = i.next();
    				   if (logEntry.getCheckpointId() > lastCheckpointSequence)
    				   {
    					   lastCheckpointSequence = logEntry.getCheckpointId();
    					   try {
    						   checkpoint = logEntry.readCheckpoint(lastCheckpointSequence);
    					   } catch (TreplicaException e) {
    						   System.out.println(e.getMessage());
    					   }
    				   }
    			   }
    			   
    			   nextCheckpoint = lastCheckpointSequence + 1;
    			   
    			   try {
    			   logOutStream.writeObject(checkpoint);
    			   } catch (IOException e) {
    				   System.out.println(e.getMessage());
    				   }
    		   }
    		   case LOAD_CHANGE_BLOCKS:
    		   {
    			   Serializable change = null;
    			   long changesCounter = logEntry.readChangesCounter();
    			   
    			   try {
    				   logOutStream.writeLong(changesCounter);
    				   logOutStream.flush();
    			   } catch (IOException e) {
    				   System.out.println(e.getMessage());
    			   }
    			   
    			   try {
    				   for (long changeIndex = 0; changeIndex < changesCounter; changeIndex++) {
    					   change = logEntry.readChange(changeIndex);
    					   
    					   logOutStream.writeObject(change);
    					   logOutStream.flush();
    				   
    				   } 
    			   } catch (TreplicaException e) {
    				   System.out.println(e.getMessage());
    			   } catch (IOException e1)  {
    				   System.out.println(e1.getMessage());
    			   }
    			   
    			   nextChangeBlock = changesCounter;
    		   }
    		   }
    		   
    	   }
    	   
       }
       }
}
