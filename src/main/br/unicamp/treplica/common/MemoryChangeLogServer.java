/*
 * Treplica - I/O Optimized Replication Middleware
 *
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

import java.io.EOFException;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.HashMap;
import java.util.NoSuchElementException;

import br.unicamp.treplica.TreplicaIOException;

public class MemoryChangeLogServer extends Thread {

    private static int DEFAULT_TCP_PORT = 6667;
    private ServerSocket server;

    protected HashMap<Integer, ChangeLogHistory> histories = 
        new HashMap<Integer, ChangeLogHistory>();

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

    @Override
    public void run() {
        while (true) {
            try {
                Socket aClient = server.accept();
                System.out.println("Connection accepted [client: "
                        + aClient.getInetAddress() + " ].");

                // Spawns a thread per request accepted
                Thread persistor = new Thread(new Persistor(aClient));
                persistor.start();
            } catch (IOException e) {
                System.out.println("Method run of MemoryChangeLogServer: " + e);
                return;
            }
        }
    }

    public void shutdown() throws IOException {
        server.close();
    }

    private class Persistor implements Runnable {

        private final boolean DEBUG = true;

        ChangeLogHistory thisHistory = null;

        private final long UNKNOWN_VALUE = -1;
        private final Serializable NULL_CHECKPOINT = "null checkpoint";

        Socket client = null;
        private ObjectInputStream fromClient = null;
        private ObjectOutputStream toClient = null;

        private long activeCheckpoint;
        private long activeChangeBlock;

        private ServerAction action;
        private int processId;

        public Persistor() {
        }

        public Persistor(Socket client) {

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
            }
        }

        public void run() {

            outerloop: while (true) {

                // begin: identification, action
                try {
                    processId = fromClient.readInt();
                } catch (EOFException e0) {
                    if (client.isInputShutdown()) {
                        System.out.println("Client closed its output stream.");
                    }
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
                    } else {
                        System.out.println("EOFException returned: "
                                + e0.getMessage());
                    }
                    break outerloop;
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
                    toClient.writeInt(processId);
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
                     * Initialization of these variables depend on the previous
                     * state of the server
                     * 
                     * FIXME: Recovery should be treated here in the near future
                     */

                    if (DEBUG) {
                        System.out.println("INIT: BEGIN");
                    }

                    activeCheckpoint = UNKNOWN_VALUE;
                    activeChangeBlock = UNKNOWN_VALUE;

                    if (DEBUG) {
                        System.out.println("INIT: activeCheckpoint : "
                                + activeCheckpoint);
                        System.out.println("INIT: activeChangeBlock : "
                                + activeChangeBlock);
                    }

                    // ***** IMPORTANT *****
                    // Exceptional processing.
                    // FIXME: Recovery should be treated here!
                    // FIXME: At normal thread death should update ledgerStore
                    // ***** IMPORTANT *****

                    if (histories.containsKey(processId)) {
                        thisHistory = histories.get(processId);
                    } else {
                        thisHistory = new ChangeLogHistory();
                        histories.put(processId, thisHistory);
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
                     * An empty checkpoint store returns -1, null as
                     * lastCheckpoint and checkpoint, respectively
                     */

                    activeCheckpoint = thisHistory.mostRecentCheckpoint();
                    checkpoint = thisHistory.readMostRecentCheckpoint();

                    if (DEBUG) {
                        System.out
                                .println("LOAD_LAST_CHECKPOINT: activeCheckpoint: "
                                        + activeCheckpoint);
                        System.out.println("LOAD_LAST_CHECKPOINT: checkpoint: "
                                + checkpoint);
                    }

                    try {
                        toClient.writeLong(activeCheckpoint);
                        toClient.flush();
                    } catch (IOException e) {
                        System.out.println("LOAD_LAST_CHECKPOINT: writeLong: "
                                + activeCheckpoint);
                        break outerloop;
                    }

                    if (checkpoint == null) {
                        checkpoint = NULL_CHECKPOINT;
                    }

                    try {
                        toClient.writeObject(checkpoint);
                        toClient.flush();
                    } catch (IOException e) {
                        System.out.println("LOAD_LAST_CHECKPOINT: writeLong: "
                                + activeCheckpoint);
                        break outerloop;
                    }

                    if (DEBUG) {
                        System.out
                                .println("LOAD_LAST_CHECKPOINT: activeCheckpoint : "
                                        + activeCheckpoint);
                        System.out.println("LOAD_LAST_CHECKPOINT: END");
                    }

                    break;
                }

                case LOAD_CHANGE_BLOCKS: {
                    Serializable change = null;

                    System.out.println("LOAD_CHANGE_BLOCS: BEGIN");

                    long numberOfChangeBlocks = 0;

                    try {
                        activeCheckpoint = fromClient.readLong();
                    } catch (EOFException e0) {
                        System.out.println("EOFException message: "
                                + e0.getMessage());
                        break outerloop;
                    } catch (IOException e1) {
                        System.out.println("IOException message: "
                                + e1.getMessage());
                        break outerloop;
                    }

                    numberOfChangeBlocks = thisHistory
                            .changesStoreReset(activeCheckpoint);

                    if (DEBUG) {
                        System.out
                                .println("LOAD_CHANGE_BLOCKS: activeCheckpoint :"
                                        + activeCheckpoint);
                        System.out
                                .println("LOAD_CHANGE_BLOCKS: numberOfChangeBlocks : "
                                        + numberOfChangeBlocks);
                    }

                    try {
                        toClient.writeLong(numberOfChangeBlocks);
                        toClient.flush();
                    } catch (IOException e) {
                        System.out
                                .println("LOAD_CHANGE_BLOCKS: writeLong: numberOfChangeBlocks: "
                                        + numberOfChangeBlocks);
                        break outerloop;
                    }

                    while (thisHistory
                            .changesStoreHasNextChange(activeCheckpoint)) {

                        try {
                            change = thisHistory
                                    .changesStoreNextChange(activeCheckpoint);

                            if (DEBUG) {
                                System.out
                                        .println("LOAD_CHANGE_BLOCKS: change : "
                                                + change);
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

                    if (DEBUG) {
                        System.out
                                .println("LOAD_CHANGE_BLOCS: nextChangeBlock : "
                                        + activeChangeBlock);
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
                        activeCheckpoint = fromClient.readLong();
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
                        activeChangeBlock = fromClient.readLong();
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
                        System.out.println("WRITE_CHANGE: nextCheckpoint : "
                                + activeCheckpoint);
                        System.out.println("WRITE_CHANGE: nextChangeBlock: "
                                + activeChangeBlock);
                        System.out.println("WRITE_CHANGE: change : " + change);
                    }

                    thisHistory.writeChange(activeCheckpoint,
                            activeChangeBlock, change);

                    try {
                        toClient.writeLong(activeChangeBlock);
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

                    if (DEBUG) {
                        System.out.println("WRITE_CHECKPOINT: BEGIN");
                    }

                    try {
                        activeCheckpoint = fromClient.readLong();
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

                    thisHistory.writeCheckpoint(activeCheckpoint, checkpoint);

                    try {
                        toClient.writeLong(activeCheckpoint);
                        toClient.flush();
                    } catch (IOException e) {
                        System.out.println("writeLong IOException: "
                                + e.getMessage());
                        break outerloop;
                    }

                    if (DEBUG) {
                        System.out
                                .println("WRITE_CHECKPOINT: activeCheckpoint : "
                                        + activeCheckpoint);
                    }

                    if (DEBUG) {
                        System.out
                                .println("WRITE_CHECKPOINT: activeCheckpoint : "
                                        + activeCheckpoint);
                        System.out
                                .println("WRITE_CHECKPOINT: nextChangeBlock: "
                                        + activeChangeBlock);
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
