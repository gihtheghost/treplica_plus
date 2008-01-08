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

package br.unicamp.treplica;

import java.io.Serializable;

/**
 * This class implements a message of the replicated state machine. <p>
 */
public class RSMMessage implements Serializable {
    private static final long serialVersionUID = 5522223923387427327L;
    
    private Command command;
    private ProcessId id;
    private int counter;
    
    /**
     * Creates a new replicated state machine message. <p>
     * 
     * @param command the command carried by this message.
     * @param id the process id identifying this message.
     * @param counter the sequential counter identifying this message.
     */
    public RSMMessage(Command command, ProcessId id, int counter) {
        this.command = command;
        this.id = id;
        this.counter = counter;
    }

    /**
     * Returns the command carried by this message. <p>
     * 
     * @return the command carried by this message.
     */
    public Command getCommand() {
        return command;
    }

    /**
     * Returns the process id identifying this message. <p>
     * 
     * @return the process id identifying this message.
     */
    public ProcessId getId() {
        return id;
    }
    
    /**
     * Returns the sequential counter identifying this message. <p>
     * 
     * @return the sequential counter identifying this message.
     */
    public int getCounter() {
        return counter;
    }

}
