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
 * This class implements a message of the state machine. <p>
 */
public class SMMessage implements Serializable {
    private static final long serialVersionUID = 5522223923387427327L;
    
    private Action action;
    private ProcessId id;
    private int counter;
    
    /**
     * Creates a new state machine message. <p>
     * 
     * @param action the action carried by this message.
     * @param id the process id identifying this message.
     * @param counter the sequential counter identifying this message.
     */
    public SMMessage(Action action, ProcessId id, int counter) {
        this.action = action;
        this.id = id;
        this.counter = counter;
    }

    /**
     * Returns the action carried by this message. <p>
     * 
     * @return the action carried by this message.
     */
    public Action getAction() {
        return action;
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
