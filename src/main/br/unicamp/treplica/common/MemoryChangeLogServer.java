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
			throw new IOException(e.getMessage());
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
		
		private final boolean DEBUG = true;

		LedgerHistory thisHistory = null;
		
		private final long UNKNOWN_VALUE = -1;
		private final Serializable NULL_CHECKPOINT = "null checkpoint";
		 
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
					
					if (DEBUG) {
						System.out.println("INIT: BEGIN");
					}
					
					lastCheckpoint = UNKNOWN_VALUE;
					nextCheckpoint = UNKNOWN_VALUE;
					nextChangeBlock = UNKNOWN_VALUE;
					
					if (DEBUG) {
						System.out.println("INIT: lastCheckpoint : " + lastCheckpoint);
						System.out.println("INIT: nextCheckpoint : " + nextCheckpoint);
						System.out.println("INIT: nextChangeBlock : " + nextChangeBlock);
					} 

					// ***** IMPORTANT *****
					// Exceptional processing.
					// FIXME: Recovery should be treated here!
					// FIXME: At normal thread death should update ledgerStore
					// ***** IMPORTANT *****

					if (ledgerHistories.containsKey(processId)) {
						thisHistory = ledgerHistories.get(processId);
					} else {
						thisHistory = new LedgerHistory();
						ledgerHistories.put(processId, thisHistory);
					}

					if (DEBUG) {
						System.out.println("INIT:   END");
					}
					
					break;
				}

				case LOAD_LAST_CHECKPOINT: {
					
					if (DEBUG) {
						System.out.println("LOAD_LAST_CHECKPOINT: BEGIN");
					}
					
					Serializable checkpoint = null;
										
					/*
					 * An empty checkpoint store returns
					 * -1, null as lastCheckpoint and checkpoint,
					 * respectively
					 */
					
					lastCheckpoint = thisHistory.mostRecentCheckpoint();
					checkpoint = thisHistory.readMostRecentCheckpoint();
					
					if (DEBUG) {
						System.out.println("LOAD_LAST_CHECKPOINT: lastCheckpoint: " + lastCheckpoint);
						System.out.println("LOAD_LAST_CHECKPOINT: checkpoint: " + checkpoint);	
					}
					
					try {
						toClient.writeLong(lastCheckpoint);
						toClient.flush();
					} catch (IOException e) {
						System.out.println("LOAD_LAST_CHECKPOINT: writeLong: " + lastCheckpoint);
						break outerloop;
					}
					
					if (checkpoint == null) {
						checkpoint = NULL_CHECKPOINT;
					}
						
					try {
						toClient.writeObject(checkpoint);
						toClient.flush();
					}  catch (IOException e) {
						System.out.println("LOAD_LAST_CHECKPOINT: writeLong: " + lastCheckpoint);
						break outerloop;
					} 
					
					nextCheckpoint = lastCheckpoint + 1;
					
					if (DEBUG) {
						System.out.println("LOAD_LAST_CHECKPOINT: nextCheckpoint : " + nextCheckpoint);
						System.out.println("LOAD_LAST_CHECKPOINT: END");
					}
					
					break;
				}

				case LOAD_CHANGE_BLOCKS: {
					Serializable change = null;
					
					System.out.println("LOAD_CHANGE_BLOCS: BEGIN");

					long numberOfChangeBlocks = 0;

					try {
						nextCheckpoint = fromClient.readLong();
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
						nextChangeBlock = fromClient.readLong();
					} catch (EOFException e0) {
						System.out.println("EOFException message: "
								+ e0.getMessage());
						break outerloop;
					} catch (IOException e1) {
						System.out.println("IOException message: "
								+ e1.getMessage());
						break outerloop;
					}
					
					/*
					 * Read changes from this History's changes store.
					 * 
					 * First, locate the Id of the last checkpoint saved into
					 */
					
					lastCheckpoint = thisHistory.mostRecentCheckpoint();
					
					if (lastCheckpoint != nextCheckpoint) {
						System.out.println("Should not enter here!");
					}
					
					numberOfChangeBlocks = thisHistory.changesStoreReset(lastCheckpoint);
					
					if (DEBUG) {
						System.out.println("LOAD_CHANGE_BLOCKS: lastCheckpoint :" + lastCheckpoint);
						System.out.println("LOAD_CHANGE_BLOCKS: numberOfChangeBlocks : " + numberOfChangeBlocks);						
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
						
						if (DEBUG) {
							System.out.println("LOAD_CHANGE_BLOCKS: change : " + change);
						}
						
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

//					nextChangeBlock = thisHistory.changesStoreNextChangeBlockId(lastCheckpoint);
//				
//					try {
//						toClient.writeLong(nextChangeBlock);
//						toClient.flush();
//					} catch (IOException e) {
//						System.out.println(e.getMessage());
//						break outerloop;
//					}
//					
					if (DEBUG) {
						System.out.println("LOAD_CHANGE_BLOCS: nextChangeBlock : " + nextChangeBlock);
						System.out.println("LOAD_CHANGE_BLOCS:   END");						
					}

					break;
				}

				case WRITE_CHANGE: {
					Serializable change = null;
					
					if (DEBUG) {
						System.out.println("WRITE_CHANGE: BEGIN");
					}
					
					try {
						nextCheckpoint = fromClient.readLong();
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
						nextChangeBlock = fromClient.readLong();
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
					
					if (DEBUG) {
						System.out.println("WRITE_CHANGE: nextCheckpoint : " + nextCheckpoint);
						System.out.println("WRITE_CHANGE: nextChangeBlock: " + nextChangeBlock);
						System.out.println("WRITE_CHANGE: change : " + change);
					}
					
					thisHistory.writeChange(nextCheckpoint, nextChangeBlock,
							change);

					try {
						toClient.writeLong(nextChangeBlock);
						toClient.flush();
					} catch (IOException e) {
						System.out.println(e.getMessage());
						break outerloop;
					}
					
					if (DEBUG) {
						System.out.println("WRITE_CHANGE: END");
					}

					break;
				}

				case WRITE_CHECKPOINT: {
					Serializable checkpoint = null;
					long auxNextCheckpoint = 0;
					
					if (DEBUG) {
						System.out.println("WRITE_CHECKPOINT: BEGIN");
					}

					try {
						auxNextCheckpoint = fromClient.readLong();
					} catch (IOException e) {
						System.out.println(e.getMessage());
						break outerloop;
					}
					
//					if (auxNextCheckpoint != nextCheckpoint - 1) {
//						System.out.println("WRITE_CHECKPOINT: received nextCheckpoint <> nextCheckpoint!");
//						break outerloop; 
//					}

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
					
					if (DEBUG) {
						System.out.println("WRITE_CHECKPOINT: nextCheckpoint : " + nextCheckpoint); 
					}


					nextCheckpoint++;
					nextChangeBlock = 0;
					
					if (DEBUG) {
						System.out.println("WRITE_CHECKPOINT: nextCheckpoint : " + nextCheckpoint); 
						System.out.println("WRITE_CHECKPOINT: nextChangeBlock: " + nextChangeBlock);
						System.out.println("WRITE_CHECKPOINT: END");
					}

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
