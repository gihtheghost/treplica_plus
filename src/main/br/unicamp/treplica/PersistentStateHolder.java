/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2007 Gustavo Maciel Dias Vieira
 *
 * This file is part of Treplica.
 *
 * Treplica is free software; you can redistribute it and/or modify it
 * under the terms of the GNU General Public License as published by the
 * Free Software Foundation; either version 2 of the License, or (at
 * your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
 * General Public License for more details.
 *
 * You should have received a copy of the GNU General Public
 * License along with this program; if not, write to the
 * Free Software Foundation, Inc., 59 Temple Place - Suite 330,
 * Boston, MA 02111-1307, USA.
 */

package br.unicamp.treplica;

import java.io.Serializable;

/**
 * This interface represents the holder of the deterministic state to be
 * made persistent by use of a persistent queue. <p>
 *
 * @author Gustavo Maciel Dias Vieira
 */
public interface PersistentStateHolder {
    
    /**
     * Takes a snapshot of the current state of the deterministic object
     * held by this object. The serializable object returned must be
     * sufficient to reconstruct the state in another context. <p>
     * 
     * @return a serializable object containing the current state held by
     *         this object. 
     */
    Serializable takeCheckpoint();
    
}
