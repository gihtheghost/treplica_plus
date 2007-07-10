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
 * This interface represents a generic process id. Any concrete implementation
 * of process id has to be comparable (consistent with equals) to establish
 * a total order among the processes and it must be serializable so it can be
 * send inside messages. <p>
 * 
 * To create a comparable class fully consistent with equals it is necessary
 * to provide implementations for the <code>compareTo</code>,
 * <code>equals</code> and <code>hashCode</code> methods.
 *
 * @author Gustavo Maciel Dias Vieira
 */
public interface ProcessId extends Serializable, Comparable {

}
