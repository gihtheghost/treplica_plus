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

package br.unicamp.treplica.common;

import br.unicamp.treplica.ProcessId;

/**
 * This class implements a test process id. <p>
 *
 * @author Gustavo Maciel Dias Vieira
 */
public class TestProcessId implements ProcessId {
    private static final long serialVersionUID = -4244260791468811295L;
    
    private int id;
    
    public TestProcessId(int id) {
        this.id = id;
    }

    /**
     * @see Object#equals(Object)
     */
    public boolean equals(Object o) {
        if (o instanceof TestProcessId) {
            return compareTo(o) == 0;
        }
        return false;
    }

    /**
     * @see Object#hashCode()
     */
    public int hashCode() {
        return id;
    }

    /**
     * @see java.lang.Comparable#compareTo(java.lang.Object)
     */
    public int compareTo(Object o) {
        if (id > ((TestProcessId) o).id) {
            return 1;
        } else if (id < ((TestProcessId) o).id) {
            return -1;
        }
        return 0;
    }
    
    public String toString() {
        return Integer.toString(id);
    }

}
