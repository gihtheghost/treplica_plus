/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2008 Gustavo Maciel Dias Vieira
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

import br.unicamp.treplica.TreplicaIOException;
import br.unicamp.treplica.TreplicaSerializationException;

/**
 * This class implements a persistent log of changes to an object, with support
 * for checkpointing. Changes can be persistently stored in the log and the
 * object can be reconstructed by replaying these changes. Checkpointing
 * is used to improve the performance of reconstruction, and can also be
 * used to reset the state of the object. <p>
 *
 * @author Gustavo Maciel Dias Vieira
 */
public class ChangeLog {
    
    private static final String CHANGE_SUFFIX = "changes";
    private static final String CHECKPOINT_SUFFIX = "checkpoint";
    
    private long nextCheckpoint;
    private long nextChangeBlock;
    private File directory;
    private FileDescriptor changesFileDescriptor;
    private ObjectOutputStream changesStream;
    
    /**
     * Creates a new persistent log, that restores data from and saves data to
     * the provided directory. <p> 
     * 
     * Before returning, this constructor will recover the current state of the
     * object by piping the most recent checkpoint and all subsequent changes
     * to a change client provided as argument.  This constructor guarantees
     * it will only call the <code>processCheckpoint()</code> method of the
     * client once, and after all changes are replayed by calling
     * <code>processChange()</code> on the client, no further calls will be
     * made. <p>
     * 
     * Ordinary errors found during this process are ignored and necessary
     * measures are taken to ensure deterministic behavior after new changes
     * or checkpoints are added to the log, without necessarily correcting
     * the error. Unexpected errors will abort the construction of the
     * persistent log. <p>
     * 
     * @param directory the directory where this persistent log stores its
     *                  data.
     * @throws TreplicaIOException if an I/O error occurs.
     * @throws TreplicaSerializationException if a serialization error occurs.
     * @see ChangeLogClient
     */
    public ChangeLog(String directory, ChangeLogClient client)
            throws TreplicaIOException, TreplicaSerializationException {
        this.directory = new File(directory);
        nextCheckpoint = 1;
        nextChangeBlock = 0;
        loadLastCheckpoint(client);
        loadChangeBlocks(client);
        try {
            FileOutputStream fileStream = new FileOutputStream(
                    generateChangeBlockName(nextCheckpoint - 1, nextChangeBlock));
            changesFileDescriptor = fileStream.getFD();
            changesStream = new ObjectOutputStream(fileStream);
        } catch (IOException e) {
            throw new TreplicaIOException(e);
        }
    }

    /**
     * Generates an appropriate name for the changes block file, using the
     * provided checkpoint and changes block sequence numbers. <p>
     * 
     * @param checkpoint the checkpoint sequence number.
     * @param changes the changes block sequence number.
     * @return The changes block file.
     */
    private File generateChangeBlockName(long checkpoint, long changes) {
        String name = directory.getPath() + File.separator +
                      checkpoint + "-" + changes + "." + CHANGE_SUFFIX;
        return new File(name);
    }

    /**
     * Generates an appropriate name for the checkpoint file, using the
     * provided checkpoint sequence number. <p>
     * 
     * @return The checkpoint file.
     */
    private File generateCheckpointName(long checkpoint) {
        String name = directory.getPath() + File.separator +
                      checkpoint + "." + CHECKPOINT_SUFFIX;
        return new File(name);
    }

    /**
     * Locates the latest checkpoint stored in the change log directory, loads
     * the checkpoint, applies it to the client and updates the local
     * checkpoint sequence number. <p>
     *  
     * @param client the client to receive the loaded checkpoint.
     * @throws TreplicaIOException if an I/O error occurs.
     * @throws TreplicaSerializationException if a serialization error occurs.
     */
    private void loadLastCheckpoint(ChangeLogClient client)
            throws TreplicaIOException, TreplicaSerializationException {
        File[] files = directory.listFiles();
        if (files == null) {
            return;
        }
        long lastChkptSequence = 0;
        File lastChkptFile = null;
        for (int i = 0; i < files.length; i++) {
            String name = files[i].getName();
            if (name.matches("\\d+\\." + CHECKPOINT_SUFFIX + "$")) {
                long sequence = Long.parseLong(name.split("\\.", 2)[0]);
                if (sequence > lastChkptSequence) {
                    lastChkptSequence = sequence;
                    lastChkptFile = files[i];
                }
            }
        }
        if (lastChkptFile != null) {
            try {
                ObjectInputStream stream = 
                    new ObjectInputStream(new FileInputStream(lastChkptFile));
                Serializable checkpoint = (Serializable) stream.readObject();
                client.processCheckpoint(checkpoint);
            } catch (IOException e) {
                throw new TreplicaIOException(e);
            } catch (ClassNotFoundException e) {
                throw new TreplicaSerializationException(e);
            }
            nextCheckpoint = lastChkptSequence + 1;
        }
    }

    /**
     * Locates all the changes blocks to the current loaded checkpoint stored
     * in the change log directory, loads and applies them to the client and
     * updates the local change block sequence number. If an error occurs
     * when reading a change block, this error is considered to be
     * deterministic and is ignored. <p>
     *  
     * @param client the client to receive the loaded changes.
     */
    private void loadChangeBlocks(ChangeLogClient client) {
        File[] files = directory.listFiles();
        if (files == null) {
            return;
        }
        long lastChkptSequence = nextCheckpoint - 1;
        TreeMap changeBlocks = new TreeMap(); /* Binary search tree */
        for (int i = 0; i < files.length; i++) {
            String name = files[i].getName();
            if (name.matches(lastChkptSequence + "-\\d+\\." + CHANGE_SUFFIX + "$")) {
                changeBlocks.put(new Long(name.split("[\\-.]", 3)[1]), files[i]);
            }
        }
        if (changeBlocks.size() > 0) {
            long sequence = -1;
            for (Iterator i = changeBlocks.entrySet().iterator(); i.hasNext(); ) {
                Map.Entry entry = (Entry) i.next();
                sequence = ((Long) entry.getKey()).longValue();
                try {
                    ObjectInputStream stream = new ObjectInputStream(
                            new FileInputStream((File) entry.getValue()));
                    while (true) {
                        try {
                            Serializable change =
                                (Serializable) stream.readObject();
                            client.processChange(change);
                        } catch (EOFException e) {
                            break;
                        }
                    }
                } catch (IOException e) {
                } catch (ClassNotFoundException e) {
                }
            }
            nextChangeBlock = sequence + 1;
        }
    }

    /**
     * Writes a change to this change log. <p>
     * 
     * FIXME: What happens to this log in case of failure writing to disk?
     * Ideally it should refuse to write anything else.
     * Change log does not tolerates failures simply signals its ocurrence.
     * 
     * @param change the change to be written.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    public void writeChange(Serializable change) throws TreplicaIOException {
        try {
            changesStream.writeObject(change);
            changesStream.flush();
            changesFileDescriptor.sync(); 
        } catch (IOException e) {
            throw new TreplicaIOException(e);
        }
    }
    
    /**
     * Writes a checkpoint to this change log. <p>
     * 
     * FIXME: What happens to this log in case of failure writing to disk?
     * Ideally it should refuse to write anything else. 
     * 
     * @param checkpoint the checkpoint to be written.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    public void writeCheckpoint(Serializable checkpoint) throws TreplicaIOException {
        try {
            FileOutputStream fileStream = 
                new FileOutputStream(generateCheckpointName(nextCheckpoint));
            ObjectOutputStream checkpointStream =
                new ObjectOutputStream(fileStream);
            checkpointStream.writeObject(checkpoint);
            checkpointStream.flush();
            fileStream.getFD().sync();
            checkpointStream.close();
        } catch (IOException e) {
            throw new TreplicaIOException(e);
        }
        nextCheckpoint++;
        nextChangeBlock = 0;
        try {
            changesStream.flush();
            changesFileDescriptor.sync();
            changesStream.close();
            FileOutputStream fileStream = new FileOutputStream(
                    generateChangeBlockName(nextCheckpoint - 1, nextChangeBlock));
            changesFileDescriptor = fileStream.getFD();
            changesStream = new ObjectOutputStream(fileStream);
        } catch (IOException e) {
            throw new TreplicaIOException(e);
        }
    }

}
