/**
 * 
 */
package br.unicamp.treplica.common;

import java.io.EOFException;
import java.io.File;
import java.io.FileDescriptor;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.util.Iterator;
import java.util.Map;
import java.util.TreeMap;
import java.util.Map.Entry;
import java.util.StringTokenizer;

import java.net.*;
import java.io.*;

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

	private String nextChangeIdentifier;
	private String nextCheckpointIdentifier;

	private ProcessId processId;

	private Socket memoryChangeLogClient;
	private String serverIP;
	private int serverPort;

	private ObjectOutputStream serverOutStream;
	private ObjectInputStream serverInStream;

	public MemoryChangeLog(String stableMedia, ChangeLogClient client)
			throws TreplicaIOException, TreplicaSerializationException {

		// Parse the IP and port of the server.
		try {
			StringTokenizer serverAddress = new StringTokenizer(stableMedia,
					":");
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

		nextCheckpoint = 1;
		nextChangeBlock = 0;
		loadLastCheckpoint(client);
		loadChangeBlocks(client);

		try {

			/**
			 * Establishes communication with the persistor located at serverIP,
			 * serverPort
			 */
			serverOutStream = new ObjectOutputStream(memoryChangeLogClient
					.getOutputStream());
			serverInStream = new ObjectInputStream(memoryChangeLogClient
					.getInputStream());

			/**
			 * Generate the identifier of this change
			 */

			nextChangeIdentifier = generateChangeBlockName(serverIP,
					nextCheckpoint - 1, nextChangeBlock);

		} catch (IOException e) {
			throw new TreplicaIOException(e);
		}
	}

	/**
	 * Generates an appropriate name for the changes block file, using the
	 * provided checkpoint and changes block sequence numbers.
	 * <p>
	 * 
	 * @param persistorIP:
	 *            the persistor host
	 * @param checkpoint :
	 *            the checkpoint sequence number.
	 * @param changes:
	 *            the changes block sequence number.
	 * @return String containing the change block name.
	 */
	private String generateChangeBlockName(String serverIP, long checkpoint,
			long changes) {
		String name = serverIP + "-" + checkpoint + "-" + changes + "-"
				+ CHANGE_SUFFIX;
		return name;
	}

	/**
	 * Generates an appropriate name for the checkpoint file, using the provided
	 * checkpoint sequence number.
	 * <p>
	 * 
	 * @return The checkpoint file.
	 */
	private String generateCheckpointName(String serverIP, long checkpoint) {
		String name = serverIP + "-" + checkpoint + "-" + CHECKPOINT_SUFFIX;
		return name;
	}

	private void loadLastCheckpoint(ChangeLogClient client)
			throws TreplicaIOException, TreplicaSerializationException {

		try {
			serverOutStream.writeObject(ServerAction.LOAD_LAST_CHECKPOINT);

			Serializable checkpoint = (Serializable) serverInStream
					.readObject();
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

			numberOfChangeBlocks = serverInStream.readLong();

			for (int i = 0; i < numberOfChangeBlocks; i++) {
				Serializable change = (Serializable) serverInStream
						.readObject();
				client.processChange(change);
			}

		} catch (IOException e) {
			throw new TreplicaIOException(e);
		} catch (ClassNotFoundException c) {
			System.out.println("MemoryChangeLog: ClassNotFoundException.");
		}

	}

	@Override
	public void writeChange(Serializable change) throws TreplicaIOException {
		try {

			// Make sure any previous write is disregarded.
			serverOutStream.reset();
			serverOutStream.writeObject(ServerAction.WRITE_CHANGE);
			serverOutStream.writeObject(processId);
			serverOutStream.writeObject(nextChangeIdentifier);
			serverOutStream.writeObject(change);
			serverOutStream.flush();

			// Tricky! What should I do if ack is bad! Similar problem is found
			// when writing changes onto disk.
			Serializable changeIdentifierAck = (Serializable) serverInStream
					.readObject();
			if (!nextChangeIdentifier.equals(changeIdentifierAck))
				throw new TreplicaIOException();

			// TCP connection is volatile
			// This is not good for performance
			// Must change to make the connections persist across state
			// transfers.
			memoryChangeLogClient.close();

		} catch (IOException e) {
			throw new TreplicaIOException(e);
		} catch (ClassNotFoundException c) {
			System.out.println("MemoryChangeLog: ClassNotFoundException.");
		}

	}

	@Override
	public void writeCheckpoint(Serializable checkpoint)
			throws TreplicaIOException {
		try {

			nextCheckpointIdentifier = generateCheckpointName(serverIP,
					nextCheckpoint);

			serverOutStream.reset();
			serverOutStream.writeObject(ServerAction.WRITE_CHECKPOINT);
			serverOutStream.writeObject(nextCheckpointIdentifier);
			serverOutStream.writeObject(checkpoint);
			serverOutStream.flush();

			// Acknowledgement
			// Tricky! What should I do if ack is bad! Similar problem is found
			// when writing changes onto disk.
			Serializable changeIdentifierAck = (Serializable) serverInStream
					.readObject();
			if (!nextChangeIdentifier.equals(changeIdentifierAck))
				throw new TreplicaIOException();

			// TCP connection is volatile
			// This is not good for performance
			// Must change to make the connections persist across state
			// transfers.
			memoryChangeLogClient.close();

		} catch (IOException e) {
			throw new TreplicaIOException(e);
		} catch (ClassNotFoundException c) {
			System.out.println("MemoryChangeLog: ClassNotFoundException.");
		}

		nextCheckpoint++;
		nextChangeBlock = 0;
		nextChangeIdentifier = generateChangeBlockName(serverIP,
				nextCheckpoint - 1, nextChangeBlock);

	}
}
