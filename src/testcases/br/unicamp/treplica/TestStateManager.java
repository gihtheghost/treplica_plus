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
 * This class implements a test state manager, with a single string
 * as state. <p>
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class TestStateManager implements StateManager {

    public static final String INITIAL = "initial"; 
    
    public String state = INITIAL;
    
    /* (non-Javadoc)
     * @see StateManager#takeCheckpoint()
     */
    public Serializable takeCheckpoint() {
        return state;
    }
    
    /* (non-Javadoc)
     * @see StateManager#restoreCheckpoint(Serializable)
     */
    public void restoreCheckpoint(Serializable checkpoint) {
        state = (String) checkpoint;
    }
    
}
