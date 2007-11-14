/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2007 Gustavo Maciel Dias Vieira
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

import java.io.File;
import java.io.FileNotFoundException;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.io.Serializable;

import br.unicamp.treplica.TreplicaIOException;

/**
 * This class implements a persistent log of events, with support for
 * checkpointing. Events can be persistently stored in the log and can
 * be retrieved since the last checkpoint. <p>
 *
 * @author Gustavo Maciel Dias Vieira
 */
public class PersistentLog {
    
    private long lastCheckpoint;
    private long lastEventLog;
    private File directory;
    private ObjectOutputStream eventsStream;
    
    /**
     * Creates a new persistent log, that saves and restores data from the
     * provided directory. <p>
     * 
     * @param directory the directory where this persistent log stores its
     *                  data.
     * @throws TreplicaIOException 
     * @throws TreplicaIOException if an I/O error occurs.
     */
    public PersistentLog(String directory) throws TreplicaIOException {
        this.directory = new File(directory);
        lastCheckpoint = 0;
        lastEventLog = 0;
        try {
            eventsStream = new ObjectOutputStream(new FileOutputStream(generateEventLogName()));
        } catch (IOException e) {
            throw new TreplicaIOException(e);
        }
    }
    
    private File generateEventLogName() {
        String name = directory.getPath() + directory.separator +
                      lastCheckpoint + "-" + lastEventLog + ".events";
        return new File(name);
    }

    private File generateCheckpointName() {
        String name = directory.getPath() + directory.separator +
                      lastCheckpoint + ".checkpoint";
        return new File(name);
    }

    public void writeEvent(Serializable event) throws TreplicaIOException {
        try {
            eventsStream.writeObject(event);
            eventsStream.flush();
        } catch (IOException e) {
            throw new TreplicaIOException(e);
        }
    }
    
    public void writeCheckpoint(Serializable checkpoint) throws TreplicaIOException {
        lastCheckpoint++;
        ObjectOutputStream checkpointStream;
        try {
            checkpointStream =
                new ObjectOutputStream(new FileOutputStream(generateCheckpointName()));
            checkpointStream.writeObject(checkpoint);
            checkpointStream.close();
        } catch (IOException e) {
            throw new TreplicaIOException(e);
        }
    }
    
    public Serializable readLastCheckpoint() {
        return null;
    }

}
