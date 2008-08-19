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

import java.io.Serializable;

import br.unicamp.treplica.TreplicaIOException;
import br.unicamp.treplica.TreplicaSerializationException;

/**
 * This interface represents a persistent log of changes to an object,
 * with support for checkpointing. Changes can be persistently stored in
 * the log and the object can be reconstructed by replaying these changes.
 * Checkpointing is used to improve the performance of reconstruction, and
 * can also be used to reset the state of the object. <p>
 *
 * @author Gustavo Maciel Dias Vieira
 */
public interface ChangeLog {

    /**
     * Opens and starts the operation of a change log. Before returning, this
     * method will recover the current state of the persistent object by piping
     * the most recent checkpoint and all subsequent changes to a change log
     * client provided as argument.  This method guarantees it will only call
     * the <code>processCheckpoint()</code> method of the client once, and
     * after all changes are replayed by calling <code>processChange()</code>
     * on the client, no further calls will be made. <p>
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
    void open(ChangeLogClient client) 
        throws TreplicaIOException, TreplicaSerializationException;
    
    /**
     * Writes a change to this change log. <p>
     * 
     * FIXME: What happens to this log in case of failure writing to disk?
     * Ideally it should refuse to write anything else. Currently, this
     * class does not tolerates failures simply signals its occurrence.
     * 
     * @param change the change to be written.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    void writeChange(Serializable change) throws TreplicaIOException;
    
    /**
     * Writes a checkpoint to this change log. <p>
     * 
     * FIXME: What happens to this log in case of failure writing to disk?
     * Ideally it should refuse to write anything else. Currently, this
     * class does not tolerates failures simply signals its occurrence.
     * 
     * @param checkpoint the checkpoint to be written.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    void writeCheckpoint(Serializable checkpoint) throws TreplicaIOException;
    
//    void close();
}
