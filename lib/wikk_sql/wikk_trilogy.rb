require 'bigdecimal'
require 'trilogy'

# Provides common front end, even if we change the connector library
# Connector is Trilogy.
module WIKK
  # WIKK_SQL wrapper for ruby trilogy gem.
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
        @my = Trilogy.new(
          # socket: "/run/mysqld/mysqld.sock",
          host:     db_config.respond_to?(:host) ? 'localhost' : nil,
          socket:   db_config.respond_to?(:socket) ? db_config.socket : nil,
          port:     db_config.respond_to?(:port) ? db_config.port : nil,
          username: db_config.dbuser,
          password: db_config.key,
          database: db_config.db
        )
      rescue StandardError => e
        @my = nil
        raise e
      end
      # @@my.reconnect = true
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
      return false if @my.nil? || @my.closed?

      return @my.ping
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
    # @raise [Trilogy] passes on Trilogy errors, freeing the result.
    # @yieldparam [Mysql::Result] @result and @affected_rows are also set.
    # @return [Trilogy::query] @result and @affected_rows are also set.
    def query(the_query)
      raise Trilogy::BaseConnectionError if @my.nil?

      # Default to returning values as an array, with no caching of previous results
      # This is consistent with ruby-mysql
      begin
        if @result != nil
          @result.free # Free any result we had left over from previous use.
          @result = nil
        end
        @affected_rows = 0 # incase this query crashes and burns, this will have a value.
        @result = @my.query(the_query)
        @affected_rows = @result.count > 0 ? @result.count : @result.affected_rows
        if block_given?
          yield @result
        else
          return @result
        end
      rescue StandardError => e
        if @result != nil
          @result = nil
        end
        raise e
      end
    end

    # Perform a transaction in the passed block.
    # RollBACK on error, otherwise COMMIT
    #
    # @yieldparam [] yields to block, where the queries are performed.
    # @raise [Trilogy] passes on Trilogy errors, freeing the result.
    def transaction
      raise Trilogy::BaseConnectionError if @my.nil?

      if block_given?
        begin
          @my.query('START TRANSACTION WITH CONSISTENT SNAPSHOT')
          yield # Start executing the query black.
          @my.query('COMMIT')
        rescue StandardError => e
          @my.query('ROLLBACK') unless @my.nil? # Crash might be related
          raise e
        end
      end
    end

    # Yields query query results row by row, as Array
    #
    # @param the_query [String]  Sql query to send to DB server.
    # @raise [Trilogy] passes on Trilogy errors, freeing the result.
    # @yieldparam [Array] each result row. Wrapper for Trilogy.each
    # @return [Array] of rows or nil if a block is given
    # @note @result and @affected_rows are also set via call to query().
    def each_row(the_query, &)
      begin
        query(the_query) # This populates @result
        unless @result.nil?
          if block_given?
            @result.each(&) # This is yielding eacm member of the result array
            return nil # @result is always cleared if a block is given
          else
            @result.rows
          end
        end
        # rescue StandardError => e
        # puts "#{e.errno}: #{e.error}"
        # raise e
      ensure
        if block_given? && @result != nil
          # No gem storage to free up
          @result = nil # Helps clean up sooner
        end
      end
    end

    alias query_array each_row

    # Yields query result row by row, as Hash, using String keys
    #
    # @param the_query [String]  Sql query to send to DB server.
    # @raise [Trilogy] passes on Trilogy errors, freeing the result.
    # @yieldparam [Hash] each result row
    # @return [Array] If no block is given:  of rows with hash keys
    # @note @result and @affected_rows are also set via call to query().
    def each_hash(the_query, _with_table_names = false, &)
      begin
        query(the_query)
        if @result != nil
          if block_given?
            @result.each_hash(&)
            return nil  # @result is always cleared if a block is given
          else
            return @result.to_a # For Trilogy, this is an array of hashes
          end
        end
        # rescue StandardError => e
        # puts "#{e.errno}: #{e.error}"
        # raise e
      ensure
        if block_given? && @result != nil
          # No gem storage to free up
          @result = nil # Allow space to be reclaimed
        end
      end
    end

    alias query_hash each_hash

    # Yields query result row by row, as Hash using Symbol keys, so can't have table names included (unless quoted eg. :"t.f").
    # This can be used with keyword arguments. eg. each_sym { |key1:, key2:, ..., **rest_of_args| do something }
    #
    # @param the_query [String]  Sql query to send to DB server.
    # @raise [Trilogy] passes on Trilogy errors, freeing the result.
    # @yieldparam [Hash] each result row
    # @return [Array] If no block is given: of hashed rows with symbol keys.
    # @note @result and @affected_rows are also set via call to query().
    def each_sym(the_query, &)
      query(the_query)
      keys = result.fields.map(&:to_sym)
      # zip produces an Array of Array for the row [[key, value], ...]
      # to_h converts the row's Array of Array to a Hash {key: value, ...}
      # the rows.map creates the Array of row hashes [ {}, ...]
      rows = result.rows.map { |row| keys.zip(row).to_h }
      if block_given?
        rows.each(&)
      else
        return rows  # For Trilogy, this is an array of hashes, indexed by symbol
      end
    end

    alias query_sym each_sym
  end
end
