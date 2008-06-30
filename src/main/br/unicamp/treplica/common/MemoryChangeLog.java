/**
 * 
 */
package br.unicamp.treplica.common;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.StringTokenizer;

import java.net.Socket;
import java.net.InetAddress;

import br.unicamp.treplica.TreplicaIOException;
import br.unicamp.treplica.TreplicaSerializationException;
import br.unicamp.treplica.ProcessId;
import br.unicamp.treplica.common.ServerAction;

/**
 * @author buzato
 * 
 */

public class MemoryChangeLog implements ChangeLog {

	protected static final String CHANGE_SUFFIX = "changes";
	protected static final String CHECKPOINT_SUFFIX = "checkpoint";

	private long nextCheckpoint;
	private long nextChangeBlock;

	private ProcessId processId;

	private Socket memoryChangeLogClient;
	private String serverIP;
	private int serverPort;

	private ObjectOutputStream serverOutStream;
	private ObjectInputStream serverInStream;
	
	ArrayList<LogEntry> cacheLogStore;

	public void initChangeLog(String stableMedia, ChangeLogClient client)
			throws TreplicaIOException, TreplicaSerializationException {

		// Parse the IP and port of the server.
		try {
			StringTokenizer serverAddress = new StringTokenizer(stableMedia, ":");
			serverIP = new String(serverAddress.nextToken());
			serverPort = (new Integer(serverAddress.nextToken())).intValue();
		} catch (Exception e) {
			System.out.println("Parameter persistor <ip><port> malformed.");
		}

		// Is the server there?
		try { /* create a client socket */
			this.memoryChangeLogClient = new Socket(InetAddress
					.getByName(serverIP), serverPort);
		} catch (IOException e) {
			throw new TreplicaIOException(e);
		}


		try {

			/**
			 * Establishes communication with the MainMemoryChangeLogServer located at serverIP,
			 * serverPort
			 */
			serverOutStream = new ObjectOutputStream(memoryChangeLogClient
					.getOutputStream());
			serverInStream = new ObjectInputStream(memoryChangeLogClient
					.getInputStream());
			
			serverOutStream.writeObject(ServerAction.INIT);
			serverOutStream.writeObject(processId);
			
			ProcessId ackProcessId;
			try {
				ackProcessId = (ProcessId) serverInStream.readObject();
				
				if (processId != ackProcessId) { throw new TreplicaIOException(); }
			} catch (ClassNotFoundException e) {}
			
			nextCheckpoint = 1;
			nextChangeBlock = 0;
			loadLastCheckpoint(client);
			loadChangeBlocks(client);

		} catch (IOException e) {
			throw new TreplicaIOException(e);
		}

	}

	private void loadLastCheckpoint(ChangeLogClient client)
			throws TreplicaIOException, TreplicaSerializationException {

		try {
			
			serverOutStream.writeObject(ServerAction.LOAD_LAST_CHECKPOINT);
			serverOutStream.writeObject(processId);
			
			long lastCheckpoint = serverInStream.readLong();
			nextCheckpoint = lastCheckpoint + 1;

			Serializable checkpoint = (Serializable) serverInStream.readObject();
			client.processCheckpoint(checkpoint);
			
		} catch (IOException e) {
			throw new TreplicaIOException(e);
		} catch (ClassNotFoundException c) {
			System.out.println("MemoryChangeLog: ClassNotFoundException.");
		}

		
	}

	private void loadChangeBlocks(ChangeLogClient client)
			throws TreplicaIOException {

		long numberOfChangeBlocks;

		try {

			serverOutStream.writeObject(ServerAction.LOAD_CHANGE_BLOCKS);
			serverOutStream.flush();

			numberOfChangeBlocks = serverInStream.readLong();
			
            long numberOfReceivedBlocks = 0;
            while (numberOfReceivedBlocks < numberOfChangeBlocks) {
            	Serializable change = (Serializable) serverInStream.readObject();
            	numberOfReceivedBlocks++;
            	client.processChange(change);
			}

		} catch (IOException e) {
			throw new TreplicaIOException(e);
		} catch (ClassNotFoundException c) {
			System.out.println("MemoryChangeLog: ClassNotFoundException.");
		}

	}

	public void writeChange(Serializable change) throws TreplicaIOException {
		try {

			// Make sure any previous write is disregarded.
			serverOutStream.reset();
			serverOutStream.writeObject(ServerAction.WRITE_CHANGE);
			serverOutStream.writeLong(nextChangeBlock);
			serverOutStream.writeObject(change);
			serverOutStream.flush();

			// Tricky! What should I do if ack is bad! Similar problem is found
			// when writing changes onto disk.
			long ackNextChangeBlock = serverInStream.readLong();
			if (ackNextChangeBlock != nextChangeBlock)
			throw new TreplicaIOException();

		} catch (IOException e) {
			throw new TreplicaIOException(e);
		}

	}

	public void writeCheckpoint(Serializable checkpoint)
			throws TreplicaIOException {
		try {

			serverOutStream.reset();
			serverOutStream.writeObject(ServerAction.WRITE_CHECKPOINT);
			serverOutStream.writeObject(nextCheckpoint);
			serverOutStream.writeObject(checkpoint);
			serverOutStream.flush();

			// Acknowledgement
			// Tricky! What should I do if ack is bad! Similar problem is found
			// when writing changes onto disk.
			Serializable ackNextCheckpoint= (Serializable) serverInStream.readObject();
			if (!ackNextCheckpoint.equals(nextCheckpoint))
				throw new TreplicaIOException();

		} catch (IOException e) {
			throw new TreplicaIOException(e);
		} catch (ClassNotFoundException c) {
			System.out.println("MemoryChangeLog: ClassNotFoundException.");
		}

		nextCheckpoint++;
		nextChangeBlock = 0;

	}
}
