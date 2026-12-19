require 'mysql' # Oddly, not 'ruby-mysql'

# Provides common front end, even if we change the connector library
# Connector is ruby-mysql native ruby gem
module WIKK
  # WIKK_SQL wrapper for ruby mysql gem.
  # @attr_reader [Numeric] affected_rows the number of rows changed, deleted, or added.
  # @attr_reader [Mysql::Result] result the last query's result
  # @attr_reader [Mysql] my the DB connection descriptor
  class SQL
    # Set up the mySQL connection.
    #
    # @param db_config [Configuration]  Configuration class, Hash, or any class with appropriate attr_readers.
    # @yieldparam [] if a block is given.
    # @return [NilClass] if block is given, and closes the mySQL connection.
    # @return [WIKK_SQL] if no block is given, and caller must call sql.close
    def connect(db_config)
      if db_config.instance_of?(Hash)
        sym = db_config.transform_keys(& :to_sym )
        db_config = Struct.new(*(k = sym.keys)).new(*sym.values_at(*k))
      end

      begin
        if db_config.host == 'localhost'
          # Using localhost tries to use a socket, rather than the loopback
          # Ruby-mysql defaults to /tmp/mysql.sock, which doesn't exist
          socket = db_config.respond_to?(:socket) ? db_config.socket : '/var/run/mysqld/mysqld.sock'
          @my = Mysql.connect(db_config.host, db_config.dbuser, db_config.key, db_config.db, nil, socket)
        else
          @my = Mysql.connect(db_config.host, db_config.dbuser, db_config.key, db_config.db )
        end
      rescue StandardError => e
        @my = nil
        raise e
      end
      raise Mysql::Error, 'Not Connected' if @my.nil?

      # @@my.reconnect = true
      @my.password = nil # Otherwise this is left in clear text.
      if block_given?
        yield
        return close
      end
      return @my
    end

    alias open connect

    # close the mySQL connection. Call only if connect was not given a block.
    #
    # @return [NilClass]
    def close
      @my.close if @my != nil
      return (@my = nil)
    end

    # Test we are connected
    def connected?
      return false if @my.nil?

      @my.ping
      return true
    rescue Mysql::Error
      return false
    end

    # Call underlying connector's escape of the query string
    # @param query_str [String] The SQL query
    # @return [String] The SQL query, escaped to remove vulnerabilities
    def escape(query_str)
      @my.escape(query_str)
    end

    # Run a query on the DB server.
    #
    # @param the_query [String]  Sql query to send to DB server.
    # @raise [Mysql] passes on Mysql errors, freeing the result.
    # @yieldparam [Mysql::Result] @result and @affected_rows are also set.
    # @return [Mysql::Result] @result and @affected_rows are also set.
    def query(the_query)
      raise Mysql::Error, 'Not Connected' if @my.nil?

      begin
        if @result != nil
          @result.free # Free any result we had left over from previous use.
          @result = nil
        end
        @affected_rows = 0 # incase this query crashes and burns, this will have a value.
        @result = @my.query(the_query)
        @affected_rows = @my.affected_rows # This is non-zero for insert/delete/update of rows
        if block_given?
          yield @result
        else
          return @result
        end
      rescue Mysql::Error => e
        if @result != nil
          @result.free # Free any result we had left over from previous use.
          @result = nil
        end
        raise e
      end
    end

    # Perform a transaction in the passed block.
    # RollBACK on error, otherwise COMMIT
    #
    # @yieldparam [] yields to block, where the queries are performed.
    # @raise [Mysql] passes on Mysql errors, freeing the result.
    def transaction
      raise Mysql::Error, 'Not Connected' if @my.nil?

      if block_given?
        begin
          @my.query('START TRANSACTION WITH CONSISTENT SNAPSHOT')
          yield # Start executing the query black.
          @my.query('COMMIT')
        rescue Mysql::Error => e
          @my.query('ROLLBACK')
          raise e
        end
      end
    end

    # Yields query query results row by row, as Array
    #
    # @param the_query [String]  Sql query to send to DB server.
    # @raise [Mysql] passes on Mysql errors, freeing the result.
    # @yieldparam [Array] each result row
    # @return [Array] Array of rows
    # @note @result and @affected_rows are also set via call to query().
    def each_row(the_query, &)
      begin
        query(the_query)
        unless @result.nil?
          @affected_rows = @result.num_rows # This is non-zero is we do a select, and get results.
          if block_given?
            @result.each(&)
          else
            result = []
            @result.each { |row| result << row }
            return result
          end
        end
        # rescue Mysql::Error => e
        # puts "#{e.errno}: #{e.error}"
        # raise e
      ensure
        if block_given? && @result != nil
          @result.free
        end
      end
    end

    alias query_array each_row

    # Yields query result row by row, as Hash, using String keys
    #
    # @param the_query [String]  Sql query to send to DB server.
    # @param with_table_names [Boolean] if TrueClass, then table names are included in the hash keys.
    # @raise [Mysql] passes on Mysql errors, freeing the result.
    # @yieldparam [Hash] each result row
    # @return [Array] all rows, if no block is given
    # @note @result and @affected_rows are also set via call to query().
    def each_hash(the_query, with_table_names = false, &)
      begin
        query(the_query)
        unless @result.nil?
          @affected_rows = @result.num_rows # This is non-zero is we do a select, and get results.
          if block_given?
            if Gem::Version.new(Mysql::VERSION) >= Gem::Version.new('4.0.0')
              @result.each_hash(with_table: with_table_names, &)
            else
              @result.each_hash(with_table_names, &)
            end
          else
            result = []
            if Gem::Version.new(Mysql::VERSION) >= Gem::Version.new('4.0.0')
              @result.each_hash(with_table: with_table_names) { |row| result << row }
            else
              @result.each_hash(with_table_names) { |row| result << row }
            end
            return result
          end
        end
        # rescue Mysql::Error => e
        # puts "#{e.errno}: #{e.error}"
        # raise e
      ensure
        if block_given? && @result != nil
          @result.free
        end
      end
    end

    alias query_hash each_hash

    # Yields query result row by row, as Hash using Symbol keys, so can't have table names included.
    # This can be used with keyword arguments. eg. each_sym { |key1:, key2:, ..., **rest_of_args| do something }
    #
    # @param the_query [String]  Sql query to send to DB server.
    # @raise [Mysql] passes on Mysql errors, freeing the result.
    # @yieldparam [Hash] each result row
    # @return [Array] if no block is given, returns an Array of Hash'd rows, with symbol as the key
    # @note @result and @affected_rows are also set via call to query().
    def each_sym(the_query)
      if block_given?
        each_hash(the_query) { |row| yield row.transform_keys(& :to_sym ) }
      else
        result = []
        each_hash(the_query) { |row| result << row.transform_keys(& :to_sym ) }
        return result
      end
    end

    alias query_sym each_sym

    # Get the database field attributes from a query result.
    #
    # @return [Array][Mysql::Field] Array of field records
    # @note fields are name (of field), table (name), def, type, length, max_length, flags,decimals
    def fetch_fields
      @result.fetch_fields
    end
  end
end
