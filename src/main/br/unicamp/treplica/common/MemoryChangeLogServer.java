package br.unicamp.treplica.common;

import java.lang.Thread;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;

import java.util.HashMap;

import java.net.ServerSocket;
import java.net.Socket;
import java.io.EOFException;

import br.unicamp.treplica.TreplicaIOException;
import br.unicamp.treplica.common.ServerAction;
import br.unicamp.treplica.NoSuchElementException;
import br.unicamp.treplica.ProcessId;

public class MemoryChangeLogServer extends Thread {

	private static int DEFAULT_TCP_PORT = 6667;
	private ServerSocket server;

	private HashMap<ProcessId, LedgerHistory> ledgerHistories = new HashMap<ProcessId, LedgerHistory>();

	public static void main(String[] args) throws IOException {

		int serverPort;

		if (args.length != 1) {
			System.out.println("Usage: MemoryChangeLogServer [serverPort]");
			System.out.println();
			System.out
					.println("Warning: serverPort not specified, using default.");
			System.out.println();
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
			server = new ServerSocket(serverPort);
			System.out.println("Listening on port: " + serverPort);
		} catch (IOException e) {
			throw new TreplicaIOException(e);
		}
		this.start();
	}

	public void run() {
		while (true) {
			try {

				Socket aClient = server.accept();
				System.out.println("Connection accepted [client: "
						+ aClient.getInetAddress() + " ].");

				// Spawns a thread per request accepted
				Thread persistor = new Thread(new Persistor(aClient,
						ledgerHistories));
				persistor.start();

			} catch (IOException e) {
				System.out.println("Method run of MemoryChangeLogServer");
			}
		}
	}

	private class Persistor implements Runnable {

		LedgerHistory thisHistory = null;

		private final long UNKNOWN_VALUE = -1;
		private final long INIT_CHECKPOINT_ID = 0;
		private final Serializable INIT_CHECKPOINT = "filler checkpoint";
		private final long INIT_CHANGE_ID = 0;
		private final Serializable INIT_CHANGE = "filler change";
		 
		Socket client = null;
		private ObjectInputStream fromClient = null;
		private ObjectOutputStream toClient = null;

		private long lastCheckpoint;
		private long nextCheckpoint;
		private long nextChangeBlock;

		private ServerAction action;
		private ProcessId processId;

		public Persistor() {
		}

		public Persistor(Socket client,
				HashMap<ProcessId, LedgerHistory> ledgerHistories) {

			this.client = client;

			action = ServerAction.WAITING;

			try {

				/* Acquire streams from persistorClient (Socket) */
				toClient = new ObjectOutputStream(client.getOutputStream());
				toClient.flush();

				fromClient = new ObjectInputStream(client.getInputStream());

			} catch (Exception se) {
				System.out.println(se.getMessage());
			}

		}

		private void closeStreams() {
			try {
				toClient.close();
				fromClient.close();
			} catch (IOException e) {
				;
			}
		}

		public void run() {

			outerloop: while (true) {

				// begin: identification, action
				try {
					processId = (ProcessId) fromClient.readObject();
				} catch (EOFException e0) {
					if (client.isInputShutdown()) {
						System.out.println("Client closed its output stream.");
						break outerloop;
					} else {
						break outerloop;
					}
				} catch (ClassNotFoundException e1) {
					System.out.println("ClassNotFoundException returned: "
							+ e1.getMessage());
					break outerloop;
				} catch (IOException e2) {
					System.out.println("IOException returned: "
							+ e2.getMessage());
					break outerloop;
				}

				try {
					action = (ServerAction) fromClient.readObject();
				} catch (EOFException e0) {
					if (client.isInputShutdown()) {
						System.out.println("Client closed its output stream.");
						break outerloop;
					} else {
						System.out.println("EOFException returned: "
								+ e0.getMessage());
						break outerloop;
					}
				} catch (ClassNotFoundException e1) {
					System.out.println("ClassNotFoundException returned: "
							+ e1.getMessage());
					break outerloop;
				} catch (IOException e2) {
					System.out.println("IOException returned: "
							+ e2.getMessage());
					break outerloop;
				}

				try {
					toClient.writeObject(processId);
					toClient.flush();
				} catch (EOFException e0) {
					break outerloop;
				} catch (IOException e1) {
					System.out.println("IOException writeObject processId");
					System.out.println(e1.getMessage());
					break outerloop;
				}
				// end: identification, action

				switch (action) {

				case INIT: {
					
					/*
					 * Initialization of these variables depend
					 * on the previous state of the server
					 * FIXME: Recovery should be treated here
					 * in the near future
					 */
					
					lastCheckpoint = UNKNOWN_VALUE;
					nextCheckpoint = UNKNOWN_VALUE;
					nextChangeBlock = UNKNOWN_VALUE;

					// ***** IMPORTANT *****
					// Exceptional processing.
					// FIXME: Recovery should be treated here!
					// FIXME: At normal thread death should update ledgerStore
					// ***** IMPORTANT *****

					if (ledgerHistories.containsKey(processId)) {
						thisHistory = ledgerHistories.get(processId);
					} else {
						thisHistory = new LedgerHistory();
						/*
						 * IMPORTANT: The initialization of the ledger history
						 * must be changed if convention that an application
						 * does not take an initial checkpoint is changed. Right
						 * now this is the convention adopted by Treplica
						 * (DiskChangeLog considers the first checkpoint as
						 * inexistent.
						 */
						thisHistory.writeCheckpoint(INIT_CHECKPOINT_ID,
								INIT_CHECKPOINT);
						thisHistory.writeChange(INIT_CHECKPOINT_ID, INIT_CHANGE_ID, INIT_CHANGE);
						ledgerHistories.put(processId, thisHistory);
					}

					break;
				}

				case LOAD_LAST_CHECKPOINT: {

					Serializable checkpoint = null;
					
					
					/*
					 * An empty checkpoint store returns
					 * -1, null as lastCheckpoint and checkpoint,
					 * respectively
					 */
					lastCheckpoint = thisHistory.lastCheckpointId();
					checkpoint = thisHistory.readLastCheckpoint();

					try {
						toClient.writeLong(lastCheckpoint);
						toClient.flush();
					} catch (IOException e) {
						System.out.println("LOAD_LAST_CHECKPOINT: writeLong: " + lastCheckpoint);
						break outerloop;
					}
						
					if (checkpoint != null) {
						try {
							toClient.writeObject(checkpoint);
							toClient.flush();
						}  catch (IOException e) {
							System.out.println("LOAD_LAST_CHECKPOINT: writeLong: " + lastCheckpoint);
							break outerloop;
						} 
					}
					
					nextCheckpoint = lastCheckpoint + 1;

					break;
				}

				case LOAD_CHANGE_BLOCKS: {
					Serializable change = null;

					long numberOfChangeBlocks = 0;

					/*
					 * Read changes from this History's changes store.
					 * 
					 * First, locate the Id of the last checkpoint saved into
					 */
					lastCheckpoint = thisHistory.lastCheckpointId();
					
					try {
					numberOfChangeBlocks = thisHistory.changesStoreReset(lastCheckpoint);
					} catch (NoSuchElementException e) {
						System.out.println("LOAD_CHANGE_BLOCKS: changeStoreReset: NoSuchElementException.");
						System.out.println("LOAD_CHANGE_BLOCKS: changeStoreReset: " + lastCheckpoint);
						break outerloop;
					}
					
					try {
						toClient.writeLong(numberOfChangeBlocks);
						toClient.flush();
					} catch (IOException e) {
						System.out.println("LOAD_CHANGE_BLOCKS: writeLong: numberOfChangeBlocks: " + numberOfChangeBlocks);
						break outerloop;
					}

					while (thisHistory.changesStoreHasNextChange(lastCheckpoint)) {

						try {
						change = thisHistory.changesStoreNextChange(lastCheckpoint);
						} catch (NoSuchElementException e) {
							break outerloop;
						}
						
						try {
							toClient.writeObject(change);
							toClient.flush();

						} catch (IOException e1) {
							System.out.println(e1.getMessage());
							break outerloop;
						}
												
					}

					if (lastCheckpoint == 0 && change.equals(INIT_CHANGE)) {
						nextChangeBlock = 0;
					} else {
						nextChangeBlock = thisHistory.changesStoreNextChangeBlockId(lastCheckpoint);
					}
					
					try {
						toClient.writeLong(nextChangeBlock);
						toClient.flush();
					} catch (IOException e) {
						System.out.println(e.getMessage());
						break outerloop;
					}

					break;
				}

				case WRITE_CHANGE: {
					Serializable change = null;
					long blockId = -1;

					try {
						blockId = fromClient.readLong();
					} catch (EOFException e0) {
						System.out.println("EOFException message: "
								+ e0.getMessage());
						break outerloop;
					} catch (IOException e1) {
						System.out.println("IOException message: "
								+ e1.getMessage());
						break outerloop;
					}

					try {
						change = (Serializable) fromClient.readObject();
					} catch (EOFException e0) {
						System.out.println(e0.getMessage());
						break outerloop;
					} catch (ClassNotFoundException e1) {
						System.out.println(e1.getMessage());
						break outerloop;
					} catch (IOException e2) {
						System.out.println(e2.getMessage());
						break outerloop;
					}
					
					if (blockId != nextChangeBlock) { 
						System.out.println("WRITE_CHANGE: blockId <> nextChangeBlock!");
						break outerloop; 
					}
					
					System.out.println("WRITE_CHANGE: nextCheckpoint : " + nextCheckpoint);
					System.out.println("WRITE_CHANGE: nextChangeBlock: " + nextChangeBlock);
					
					thisHistory.writeChange(nextCheckpoint, nextChangeBlock,
							change);

					try {
						toClient.writeLong(nextChangeBlock);
						toClient.flush();
					} catch (IOException e) {
						System.out.println(e.getMessage());
						break outerloop;
					}

					break;
				}

				case WRITE_CHECKPOINT: {
					Serializable checkpoint = null;

					try {
						nextCheckpoint = fromClient.readLong();
					} catch (IOException e) {
						System.out.println(e.getMessage());
						break outerloop;
					}

					try {
						checkpoint = (Serializable) fromClient.readObject();
					} catch (IOException e) {
						System.out.println(e.getMessage());
                        break outerloop;
					} catch (ClassNotFoundException e1) {
						System.out.println(e1.getMessage());
						break outerloop;
					}

					thisHistory.writeCheckpoint(nextCheckpoint, checkpoint);

					try {
						toClient.writeLong(nextCheckpoint);
						toClient.flush();
					} catch (IOException e) {
						System.out.println("writeLong IOException: "
								+ e.getMessage());
						break outerloop;
					}

					nextCheckpoint++;
					nextChangeBlock = 0;

					break;

				}

				default: {
					System.out
							.println("Persistor: Unexpected persistor state.");
				}
				}

			} // end of outerloop

			closeStreams();

		}

	}
}
