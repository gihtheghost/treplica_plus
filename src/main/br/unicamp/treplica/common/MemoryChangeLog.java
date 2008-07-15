/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2008 Gustavo Maciel Dias Vieira
 * Copyright © 2008 Luiz Eduardo Buzato
 *
 * This file is part of Treplica.
 *
 * Treplica is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

package br.unicamp.treplica.common;

import java.io.IOException;
import java.io.EOFException;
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
 * 
 * MemoryChangeLog implements the client side of the main-memory store for Treplica
 * ledgers. Changes made to the ledger are stored in the remote log server and can
 * be used to recover the state of the ledger upon recovery. Checkpointing is used
 * to improve the performance of reconstruction, and can also be used to reset
 * the state of the application.
 * 
 * @author Luiz Eduardo Buzato
 * 
 */

public class MemoryChangeLog implements ChangeLog {
	
	private final long UNKNOWN_CHECKPOINT = -1; 
	private final long UNKNOWN_CHANGE_BLOCK = -1;
	private final Serializable NULL_CHECKPOINT = "null checkpoint";
	
	private long nextCheckpoint;
	private long nextChangeBlock;

	private ProcessId processId;

	private Socket theServer;
	private String serverIP;
	private int serverPort;

	private ObjectOutputStream toServer;
	private ObjectInputStream fromServer;

	ArrayList<LogEntry> cacheLogStore;
	
	/**
	 * openChangeLog
	 * 
	 * @param stableMedia: <ip>:<port> of the MemoryChangeLogServer
	 * @param client: the ChangeLog client (Scribe).
	 * 
	 */

	public void openChangeLog(String stableMedia, ChangeLogClient client)
			throws TreplicaIOException {

		// Parse the IP and port of the server.
		try {
			StringTokenizer serverAddress = new StringTokenizer(stableMedia,
					":");
			serverIP = new String(serverAddress.nextToken());
			serverPort = (new Integer(serverAddress.nextToken())).intValue();
		} catch (Exception e) {
			System.out.println("Parameter persistor <ip><port> malformed.");
			System.out.println("Message returned by exception: "
					+ e.getMessage());
		}
		
		
        // Recovery (discovery) must be handled here in the future.
		// Is the server there?
		try { /* create a client socket */
			this.theServer = new Socket(InetAddress.getByName(serverIP),
					serverPort);
			System.out.println("Connect to server at: " + serverIP + ":"
					+ serverPort);
		} catch (IOException e) {
			System.out.println("Socket connection failed.");
			System.out.println("Message returned by exception: "
					+ e.getMessage());
		}

		/*
		 * Establishes communication with the MainMemoryChangeLogServer located
		 * at serverIP, serverPort
		 */
		try {
			toServer = new ObjectOutputStream(theServer.getOutputStream());
			toServer.flush();
			fromServer = new ObjectInputStream(theServer.getInputStream());

			// begin: identification, action
			// begin: INIT
			toServer.writeObject(processId);
			toServer.flush();
			toServer.writeObject(ServerAction.INIT);
			toServer.flush();
		} catch (IOException e) {
			System.out
					.println("serverOutStream or serverInStream setup failed.");
			System.out.println("IOException returned: " + e.getMessage());
		}

		ProcessId ackProcessId;

		try {
			ackProcessId = (ProcessId) fromServer.readObject();

			if (processId != ackProcessId) {
				System.out
						.println("Inconsistent ProcessId returned by server.");
				closeChangeLog();
			}
		} catch (EOFException e0) {
			if (theServer.isInputShutdown()) {
				System.out.println("readObject isInputShutdown: "
						+ e0.getMessage());
				closeChangeLog();
			} else {
				System.out.println("readObject EOFException: "
						+ e0.getMessage());
				closeChangeLog();
			}
		} catch (ClassNotFoundException e1) {
			System.out.println("readObject ClassNotFoundException: "
					+ e1.getMessage());
			closeChangeLog();
		} catch (IOException e2) {
			System.out.println("readObject IOException: " + e2.getMessage());
			closeChangeLog();
		}
		// end: identification, action
		// end: INIT

		nextCheckpoint = UNKNOWN_CHECKPOINT;
		nextChangeBlock = UNKNOWN_CHANGE_BLOCK;

		try {
			loadLastCheckpoint(client);
		} catch (TreplicaSerializationException e) {
			System.out.println("loadLastCheckpoint raised: " + e.getMessage());
		}
		
		System.out.println("[after INIT] nextCheckpoint= " + nextCheckpoint);

		try {
			loadChangeBlocks(client);
		} catch (TreplicaIOException e) {
			System.out.println("loadChangeBlocks raised: " + e.getMessage());
		}
		
		System.out.println("[after INIT] nextChangeBlock= " + nextChangeBlock);

	}

	public void closeChangeLog() {
		try {
			toServer.close();
			fromServer.close();
			theServer.close();
		} catch (IOException e) {
			System.out.println("closeChangeLog close: " + e.getMessage());
		}
	}

	public void loadLastCheckpoint(ChangeLogClient client)
			throws TreplicaIOException, TreplicaSerializationException {

		Serializable checkpoint = null;
		long lastCheckpoint = -1;

		ProcessId ackProcessId = null;

		// begin identification, action
		try {
			toServer.writeObject(processId);
			toServer.flush();
			toServer.writeObject(ServerAction.LOAD_LAST_CHECKPOINT);
			toServer.flush();
		} catch (IOException e) {
			System.out.println("IOException returned: " + e.getMessage());
		}

		try {
			ackProcessId = (ProcessId) fromServer.readObject();

			if (processId != ackProcessId) {
				System.out
						.println("Inconsistent ProcessId returned by server.");
				closeChangeLog();
			}

		} catch (EOFException e0) {
			if (theServer.isInputShutdown()) {
				System.out.println("Server closed its output stream.");
				closeChangeLog();
			} else {
				System.out.println("EOFException returned: " + e0.getMessage());
				closeChangeLog();
			}
		} catch (ClassNotFoundException e1) {
			System.out.println("ClassNotFoundException returned: "
					+ e1.getMessage());
			closeChangeLog();
		} catch (IOException e2) {
			System.out.println("IOException returned: " + e2.getMessage());
			closeChangeLog();
		}
		// end: identification, action

		// begin: LOAD_LAST_CHECKPOINT
		try {
			lastCheckpoint = (long) fromServer.readLong();

		} catch (EOFException e0) {
			if (theServer.isInputShutdown()) {
				System.out.println("Server closed its output stream.");
				closeChangeLog();
			} else {
				System.out.println("EOFException returned: " + e0.getMessage());
				closeChangeLog();
			}
		} catch (IOException e2) {
			System.out.println("IOException returned: " + e2.getMessage());
			closeChangeLog();
		}
		
		nextCheckpoint = lastCheckpoint + 1;
		nextChangeBlock = 0;
		
		System.out.println("LOAD_LAST_CHECKPOINT: lastCheckpoint : " + lastCheckpoint);
		System.out.println("LOAD_LAST_CHECKPOINT: nextCheckpoint : " + nextCheckpoint);
		
		try {
			checkpoint = (Serializable) fromServer.readObject();
		} catch (EOFException e0) {
			if (theServer.isInputShutdown()) {
				System.out.println("Server closed its output stream.");
				closeChangeLog();
			} else {
				System.out.println("EOFException returned: " + e0.getMessage());
				closeChangeLog();
			}
		} catch (ClassNotFoundException e1) {
			System.out.println("ClassNotFoundException returned: "
					+ e1.getMessage());
			closeChangeLog();
		} catch (IOException e2) {
			System.out.println("IOException returned: " + e2.getMessage());
			closeChangeLog();
		}
		
		System.out.println("LOAD_LAST_CHECKPOINT: checkpoint: " + checkpoint);
		if (!checkpoint.equals(NULL_CHECKPOINT)) {
			client.processCheckpoint(checkpoint);
		}
		
		// end: LOAD_LAST_CHECKPOINT
	}

	public void loadChangeBlocks(ChangeLogClient client)
			throws TreplicaIOException {

		long numberOfChangeBlocks = -1;
		ProcessId ackProcessId = null;
		Serializable change = null;

		// begin: identification, action
		try {
			toServer.writeObject(processId);
			toServer.flush();
			toServer.writeObject(ServerAction.LOAD_CHANGE_BLOCKS);
			toServer.flush();
		} catch (IOException e) {
			System.out.println("IOException returned: " + e.getMessage());
		}

		try {
			ackProcessId = (ProcessId) fromServer.readObject();

			if (processId != ackProcessId) {
				System.out
						.println("Inconsistent ProcessId returned by server.");
				closeChangeLog();
			}

		} catch (EOFException e0) {
			if (theServer.isInputShutdown()) {
				System.out.println("Server closed its output stream.");
				closeChangeLog();
			} else {
				System.out.println("EOFException returned: " + e0.getMessage());
				closeChangeLog();
			}
		} catch (ClassNotFoundException e1) {
			System.out.println("ClassNotFoundException returned: "
					+ e1.getMessage());
			closeChangeLog();
		} catch (IOException e2) {
			System.out.println("IOException returned: " + e2.getMessage());
			closeChangeLog();
		}
		// end: identification, action

		// begin: LOAD_CHANGE_BLOCKS
		
		try {
			toServer.writeLong(nextCheckpoint);
			toServer.flush();
			toServer.writeLong(nextChangeBlock);
			toServer.flush();
		} catch (IOException e) {
			System.out.println("writeObject IOException " + e.getMessage());
			closeChangeLog();
		}
		
		try {
			numberOfChangeBlocks = fromServer.readLong();
			if (numberOfChangeBlocks < 0) {
				System.out
						.println("Server returned inconsistent numberOfChangeBlocks.");
				closeChangeLog();
			}
		} catch (EOFException e0) {
			if (theServer.isInputShutdown()) {
				System.out.println("Server closed its output stream.");
				closeChangeLog();
			} else {
				System.out.println("EOFException returned: " + e0.getMessage());
				closeChangeLog();
			}
		} catch (IOException e2) {
			System.out.println("IOException returned: " + e2.getMessage());
			closeChangeLog();
		}

		System.out.println("LOAD_CHANGE_BLOCKS: readLong: numberOfChangeBlocks: " + numberOfChangeBlocks);
		
		long numberOfReceivedBlocks = 0;
		while (numberOfReceivedBlocks < numberOfChangeBlocks) {
			
			try {
				change = (Serializable) fromServer.readObject();
			} catch (EOFException e0) {
				if (theServer.isInputShutdown()) {
					System.out.println("Server closed its output stream.");
					closeChangeLog();
					break;
				} else {
					System.out.println("EOFException returned: "
							+ e0.getMessage());
					closeChangeLog();
					break;
				}
			} catch (ClassNotFoundException e1) {
				System.out.println("ClassNotFoundException returned: "
						+ e1.getMessage());
				closeChangeLog();
				break;
			} catch (IOException e2) {
				System.out.println("IOException returned: " + e2.getMessage());
				closeChangeLog();
				break;
			}
			
			if (change != null) {
			client.processChange(change);
			 }
			
			numberOfReceivedBlocks++;
		} // end of while

//		try {
//			nextChangeBlock = fromServer.readLong();
//			if (numberOfChangeBlocks < 0) {
//				System.out
//						.println("Server returned inconsistent numberOfChangeBlocks.");
//				closeChangeLog();
//			}
//		} catch (EOFException e0) {
//			if (theServer.isInputShutdown()) {
//				System.out.println("Server closed its output stream.");
//				closeChangeLog();
//			} else {
//				System.out.println("EOFException returned: " + e0.getMessage());
//				closeChangeLog();
//			}
//		} catch (IOException e2) {
//			System.out.println("IOException returned: " + e2.getMessage());
//			closeChangeLog();
//		}
		// end: LOAD_CHANGE_BLOCKS
	}

	public void writeChange(Serializable change) throws TreplicaIOException {
		ProcessId ackProcessId = null;
		long ackNextChangeBlock = -1;

		// begin: identification, action
		try {
			toServer.writeObject(processId);
			toServer.flush();
			toServer.writeObject(ServerAction.WRITE_CHANGE);
			toServer.flush();
		} catch (IOException e) {
			System.out.println("writeObject IOException" + e.getMessage());
			closeChangeLog();
		}

		try {
			ackProcessId = (ProcessId) fromServer.readObject();

			if (processId != ackProcessId) {
				System.out
						.println("Inconsistent ProcessId returned by server.");
				closeChangeLog();
			}
		} catch (EOFException e0) {
			if (theServer.isInputShutdown()) {
				System.out.println("Server closed its output stream.");
				closeChangeLog();
			} else {
				System.out.println("EOFException returned: " + e0.getMessage());
				closeChangeLog();
			}
		} catch (ClassNotFoundException e1) {
			System.out.println("ClassNotFoundException returned: "
					+ e1.getMessage());
			closeChangeLog();
		} catch (IOException e2) {
			System.out.println("IOException returned: " + e2.getMessage());
			closeChangeLog();
		}
		// end: identification, action

		// begin: WRITE_CHANGE
		
		try {
			toServer.writeLong(nextCheckpoint);
			toServer.flush();
			toServer.writeLong(nextChangeBlock);
			toServer.flush();
			toServer.writeObject(change);
			toServer.flush();
		} catch (IOException e) {
			System.out.println("writeObject IOException " + e.getMessage());
			closeChangeLog();
		}

		try {
			ackNextChangeBlock = fromServer.readLong();
			if (ackNextChangeBlock != nextChangeBlock) {
				System.out
						.println("Server returned inconsistent numberOfChangeBlocks.");
				closeChangeLog();
			}
		} catch (EOFException e0) {
			if (theServer.isInputShutdown()) {
				System.out.println("Server closed its output stream.");
				closeChangeLog();
			} else {
				System.out.println("EOFException returned: " + e0.getMessage());
				closeChangeLog();
			}
		} catch (IOException e2) {
			System.out.println("IOException returned: " + e2.getMessage());
			closeChangeLog();
		}
		// end: WRITE_CHANGE
	}

	public void writeCheckpoint(Serializable checkpoint)
			throws TreplicaIOException {

		long ackNextCheckpoint = -1;
		ProcessId ackProcessId = null;

		// begin: identification, action
		try {
			toServer.writeObject(processId);
			toServer.flush();
			toServer.writeObject(ServerAction.WRITE_CHECKPOINT);
			toServer.flush();
		} catch (IOException e) {
			System.out.println("writeObject IOException: " + e.getMessage());
			closeChangeLog();
		}

		try {
			ackProcessId = (ProcessId) fromServer.readObject();

			if (processId != ackProcessId) {
				System.out
						.println("Inconsistent ProcessId returned by server.");
				closeChangeLog();
			}
		} catch (EOFException e0) {
			if (theServer.isInputShutdown()) {
				System.out.println("Server closed its output stream.");
				closeChangeLog();
			} else {
				System.out.println("EOFException returned: " + e0.getMessage());
				closeChangeLog();
			}
		} catch (ClassNotFoundException e1) {
			System.out.println("ClassNotFoundException returned: "
					+ e1.getMessage());
			closeChangeLog();
		} catch (IOException e2) {
			System.out.println("IOException returned: " + e2.getMessage());
			closeChangeLog();
		}
		// end: identification, action

		// begin: WRITE_CHECKPOINT
		
		nextCheckpoint++;
		nextChangeBlock = 0;
		try {
			toServer.writeLong(nextCheckpoint);
			toServer.flush();
			toServer.writeObject(checkpoint);
			toServer.flush();
		} catch (IOException e) {
			System.out.println("writeObject IOException: " + e.getMessage());
			closeChangeLog();
		}

		try {
			ackNextCheckpoint = fromServer.readLong();
			if (ackNextCheckpoint != nextCheckpoint) {
				System.out
						.println("Server returned inconsistent nextCheckpoint.");
				closeChangeLog();
			}
		} catch (EOFException e0) {
			if (theServer.isInputShutdown()) {
				System.out.println("Server closed its output stream.");
				closeChangeLog();
			} else {
				System.out.println("EOFException returned: " + e0.getMessage());
				closeChangeLog();
			}
		} catch (IOException e2) {
			System.out.println("IOException returned: " + e2.getMessage());
			closeChangeLog();
		}

		// end: WRITE_CHECKPOINT

	}
}
