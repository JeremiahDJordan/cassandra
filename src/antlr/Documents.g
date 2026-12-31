/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/*
 * Conditions on paths in documents. They have a file of their own because the parser of each file is a class, and Java limits the constants of one.
 */
parser grammar Documents;

options {
    language = Java;
}

@members {
    /** Without this the error would only be printed, and the statement would be executed without the condition. */
    @Override
    public void displayRecognitionError(String[] tokenNames, RecognitionException e)
    {
        gCql.displayRecognitionError(tokenNames, e);
    }

    private void addRecognitionError(String msg)
    {
        gCql.addRecognitionError(msg);
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // Recovery methods are overridden to avoid wasting work on recovering from errors when the result will be
    // ignored anyway.
    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    @Override
    protected Object recoverFromMismatchedToken(IntStream input, int ttype, BitSet follow) throws RecognitionException
    {
        throw new MismatchedTokenException(ttype, input);
    }

    @Override
    public void recover(IntStream input, RecognitionException re)
    {
        // Do nothing.
    }
}

/**
 * What a NOT ( .. ) on documents begins with. On columns it takes one relation, which has a negation of its own.
 */
startOfDocumentCondition
    : '(' startOfDocumentCondition
    | K_NOT '(' startOfDocumentCondition
    | cident ('.' | '[')
    | (IDENT | geoFunction) '(' cident ('.' | '[')
    ;

documentCondition[WhereClause.Builder clauses, DocumentPath path]
    : type=relationType t=term { $clauses.add(new PathRelation(path, type, t)); }
    | K_BETWEEN lo=term K_AND hi=term
        {
            $clauses.startEnclosure();
            $clauses.add(new PathRelation(path, Operator.GTE, lo));
            $clauses.setCurrentOperator("AND");
            $clauses.add(new PathRelation(path, Operator.LTE, hi));
            $clauses.endEnclosure();
        }
    | K_IS K_NULL { $clauses.add(new PathRelation(path, Operator.IS_NULL, Constants.NULL_LITERAL)); }
    | K_IS K_NOT K_NULL { $clauses.add(new PathRelation(path, Operator.IS_NOT, Constants.NULL_LITERAL)); }
    | K_IS K_MISSING { $clauses.add(PathRelation.missing(path, true)); }
    | K_IS K_NOT K_MISSING { $clauses.add(PathRelation.missing(path, false)); }
    | K_IN list=documentValues[path, Operator.IN] { $clauses.add(list); }
    | K_NOT K_IN list=documentValues[path, Operator.NOT_IN] { $clauses.add(list); }
    | K_CONTAINS
        ( ('(' comparatorType ')')=> t=term { $clauses.add(new PathRelation(path, Operator.CONTAINS, t)); }
        | ('(' startOfElementClause)=> body=elementsBody[path] { $clauses.addElements(List.of(path), body); }
        | it=inequalityType t=term { $clauses.add(new PathRelation(path, Operator.containsElement(false, it), t)); }
        | t=term { $clauses.add(new PathRelation(path, Operator.CONTAINS, t)); }
        )
    | K_NOT K_CONTAINS
        ( ('(' comparatorType ')')=> t=term { $clauses.add(new PathRelation(path, Operator.NOT_CONTAINS, t)); }
        | ('(' startOfElementClause)=> elementsBody[path] { addRecognitionError("NOT CONTAINS can't have conditions in parentheses. Write NOT (" + path.fullName() + " CONTAINS (..))"); }
        | t=term { $clauses.add(new PathRelation(path, Operator.NOT_CONTAINS, t)); }
        )
    | K_LIKE t=term (K_ESCAPE e=likeEscape)? { $clauses.add(PathRelation.pattern(path, Operator.LIKE, t, e)); }
    | K_NOT K_LIKE t=term (K_ESCAPE e=likeEscape)?
        {
            WhereClause.Builder negated = new WhereClause.Builder();
            negated.add(PathRelation.pattern(path, Operator.LIKE, t, e));
            $clauses.addNegation(negated);
        }
    | K_TOKEN_LIKE t=term (K_ESCAPE e=likeEscape)? { $clauses.add(PathRelation.pattern(path, Operator.TOKEN_LIKE, t, e)); }
    | (K_REGEX | K_RLIKE) t=term { $clauses.add(PathRelation.pattern(path, Operator.REGEX, t, null)); }
    | (K_TOKEN_REGEX | K_TOKEN_RLIKE) t=term { $clauses.add(PathRelation.pattern(path, Operator.TOKEN_REGEX, t, null)); }
    | K_FUZZY t=term (TILDE edits=intValue)? { $clauses.add(PathRelation.pattern(path, Operator.FUZZY, t, edits)); }
    | K_TOKEN_FUZZY t=term (TILDE edits=intValue)? { $clauses.add(PathRelation.pattern(path, Operator.TOKEN_FUZZY, t, edits)); }
    ;

elementsBody[DocumentPath array] returns [WhereClause.Builder body]
    @init { $body = new WhereClause.Builder(); }
    : '(' ( ('[')=> documentStep { addRecognitionError("A condition in CONTAINS (..) on " + array.fullName() + " can't begin with a place. Use one condition on " + array.fullName() + "[*] with this place behind it"); } conditionInElements[$body, array.element()]
          | elementClause[$body, array.element()] )
      ')'
    ;

documentValues[DocumentPath path, Operator operator] returns [PathRelation relation]
    : ('(' comparatorType ')' (QMARK | ':'))=> '(' c=comparatorType ')' m=documentMarker { $relation = new PathRelation(path, operator, new TypeCast(c, m)); }
    | values=singleColumnInValues { $relation = PathRelation.in(path, operator, values); }
    | m=documentMarker { $relation = new PathRelation(path, operator, m); }
    ;

documentMarker returns [Term.Raw marker]
    : ':' id=noncol_ident   { $marker = gCql.gParser.newBindVariables(id); }
    | QMARK                 { $marker = gCql.gParser.newBindVariables(null); }
    ;

documentPath returns [DocumentPath path]
    @init { List<DocumentPath.Step> steps = new ArrayList<>(); }
    : c=cident (s=documentStep { steps.add(s); })+ { $path = new DocumentPath(c, steps); }
    ;

documentStep returns [DocumentPath.Step step]
    : '.' m=documentMember { $step = m; }
    | '[' ( t=term { $step = DocumentPath.Step.inBrackets(t); } | '\*' { $step = DocumentPath.Step.inBrackets(null); } ) ']'
    ;

documentMember returns [DocumentPath.Step step]
    : t=( IDENT | QUOTED_NAME | BOOLEAN | K_SELECT | K_FROM | K_AS | K_WHERE | K_AND | K_KEY | K_KEYS | K_ENTRIES | K_FULL | K_INSERT | K_UPDATE | K_WITH | K_LIMIT | K_OFFSET | K_PER | K_PARTITION | K_USING | K_USE | K_DISTINCT | K_COUNT | K_SET | K_BEGIN | K_UNLOGGED | K_BATCH | K_APPLY | K_TRUNCATE | K_DELETE | K_IN | K_CREATE | K_SCHEMA | K_KEYSPACE | K_KEYSPACES | K_COLUMNFAMILY | K_TABLES | K_MATERIALIZED | K_VIEW | K_INDEX | K_CUSTOM | K_ON | K_TO | K_DROP | K_PRIMARY | K_INTO | K_VALUES | K_TIMESTAMP | K_TTL | K_CAST | K_ALTER | K_RENAME | K_ADD | K_TYPE | K_TYPES | K_COMPACT | K_STORAGE | K_ORDER | K_BY | K_ASC | K_DESC | K_ALLOW | K_FILTERING | K_IF | K_IS | K_CONTAINS | K_GROUP | K_CLUSTER | K_INTERNALS | K_ONLY | K_GRANT | K_ALL | K_PERMISSION | K_PERMISSIONS | K_OF | K_REVOKE | K_MODIFY | K_AUTHORIZE | K_DESCRIBE | K_EXECUTE | K_NORECURSIVE | K_MBEAN | K_MBEANS | K_USER | K_USERS | K_ROLE | K_ROLES | K_SUPERUSER | K_NOSUPERUSER | K_PASSWORD | K_HASHED | K_LOGIN | K_NOLOGIN | K_OPTIONS | K_ACCESS | K_DATACENTERS | K_CIDRS | K_IDENTITY | K_CLUSTERING | K_ASCII | K_BIGINT | K_BLOB | K_BOOLEAN | K_COUNTER | K_DECIMAL | K_DOUBLE | K_DURATION | K_FLOAT | K_INET | K_INT | K_SMALLINT | K_TINYINT | K_TEXT | K_UUID | K_VARCHAR | K_VARINT | K_TIMEUUID | K_TOKEN | K_WRITETIME | K_MAXWRITETIME | K_DATE | K_TIME | K_GEO_DISTANCE | K_GEO_WITHIN | K_GEO_WITHIN_BOX | K_GEO_INTERSECTS | K_GEO_CONTAINS | K_NULLS | K_FIRST | K_LAST | K_NULL | K_NOT | K_EXISTS | K_MAP | K_LIST | K_POSITIVE_NAN | K_NEGATIVE_NAN | K_POSITIVE_INFINITY | K_NEGATIVE_INFINITY | K_TUPLE | K_TRIGGER | K_STATIC | K_FROZEN | K_FUNCTION | K_FUNCTIONS | K_AGGREGATE | K_AGGREGATES | K_SFUNC | K_STYPE | K_FINALFUNC | K_INITCOND | K_RETURNS | K_CALLED | K_INPUT | K_LANGUAGE | K_OR | K_REPLACE | K_DETERMINISTIC | K_MONOTONIC | K_JSON | K_DEFAULT | K_UNSET | K_LIKE | K_TOKEN_LIKE | K_TOKEN_REGEX | K_TOKEN_RLIKE | K_TOKEN_FUZZY | K_NORMALIZED | K_BETWEEN | K_REGEX | K_RLIKE | K_FUZZY | K_ESCAPE | K_MASKED | K_UNMASK | K_SELECT_MASKED | K_VECTOR | K_EDGE | K_VERTEX | K_LABEL | K_DROPPED | K_COLUMN | K_RECORD | K_ANN | K_BM25 | K_FACET | K_RANGES | K_QUERIES | K_TOP | K_MISSING ) { $step = DocumentPath.Step.named($t.text, $t.type == QUOTED_NAME); }
    ;

geoFunction
    : K_GEO_DISTANCE
    | K_GEO_WITHIN
    | K_GEO_WITHIN_BOX
    | K_GEO_INTERSECTS
    | K_GEO_CONTAINS
    ;

documentGeoRelation returns [PathRelation relation]
    : K_GEO_DISTANCE '(' path=documentPath ',' point=term ')' type=relationType distance=term
        { $relation = PathRelation.geoDistance(path, point, type, distance); }
    | K_GEO_WITHIN '(' path=documentPath ',' polygon=term ')'
        { $relation = PathRelation.geo(path, GeoRestriction.Kind.WITHIN_POLYGON, List.of(polygon)); }
    | K_GEO_WITHIN_BOX '(' path=documentPath ',' southwest=term ',' northeast=term ')'
        { $relation = PathRelation.geo(path, GeoRestriction.Kind.WITHIN_BOX, List.of(southwest, northeast)); }
    | K_GEO_INTERSECTS '(' path=documentPath ',' polygon=term ')'
        { $relation = PathRelation.geo(path, GeoRestriction.Kind.INTERSECTS, List.of(polygon)); }
    | K_GEO_CONTAINS '(' path=documentPath ',' point=term ')'
        { $relation = PathRelation.geo(path, GeoRestriction.Kind.CONTAINS, List.of(point)); }
    ;

/**
 * What is written behind a path with [*] is about one element.
 */
conditionInElements[WhereClause.Builder clauses, DocumentPath path]
    @init {
        boolean hasElements = path.hasAnyElement();
        WhereClause.Builder body = hasElements ? new WhereClause.Builder() : clauses;
    }
    : documentCondition[body, path.ofElement()] { if (hasElements) $clauses.addElements(path.arrays(), body); }
    ;

/**
 * Conditions on one element of an array, whose paths begin at the element.
 */
elementClause[WhereClause.Builder clauses, DocumentPath element]
    : elementExpression[$clauses, element] (booleanOp[$clauses] elementExpression[$clauses, element])*
    ;

elementExpression[WhereClause.Builder clauses, DocumentPath element]
    options { k = 2; }
    @init { WhereClause.Builder negated = new WhereClause.Builder(); }
    : (K_NOT '(')=> K_NOT '(' elementClause[negated, element] ')' { $clauses.addNegation(negated); }
    | '(' { $clauses.startEnclosure(); } elementClause[$clauses, element] ')' { $clauses.endEnclosure(); }
    | elementRelation[$clauses, element]
    ;

elementRelation[WhereClause.Builder clauses, DocumentPath element]
    options { k = 1; }
    // a member can also have the name of an operator, and before a value a colon searches it for words
    : ( K_IS K_NOT? (K_NULL | K_MISSING) | K_NOT (K_IN | K_LIKE | K_CONTAINS)
      | (K_IN | K_BETWEEN | K_CONTAINS | K_LIKE | K_REGEX | K_RLIKE | K_FUZZY | K_TOKEN_LIKE | K_TOKEN_REGEX | K_TOKEN_RLIKE | K_TOKEN_FUZZY) ':' noncol_ident
      )=> documentCondition[$clauses, element]
    | (documentMember ('.' | '[' | startOfCondition))=> path=elementPath[element] conditionInElements[$clauses, path]
    | (IDENT '(')=> f=IDENT '(' path=elementPath[element] ')' type=relationType t=term
        {
            if (!$f.text.equalsIgnoreCase("collection_count"))
                addRecognitionError("Only collection_count can be used on a document path in a condition");
            $clauses.addOnDocument(PathRelation.length(path, type, t));
        }
    | (geoFunction '(')=> g=elementGeoRelation[element] { $clauses.addOnDocument(g); }
    | documentCondition[$clauses, element]
    ;

elementPath[DocumentPath element] returns [DocumentPath path]
    @init { List<DocumentPath.Step> steps = new ArrayList<>(); }
    : m=documentMember { steps.add(m); } (s=documentStep { steps.add(s); })* { $path = element.in(steps); }
    ;

elementGeoRelation[DocumentPath element] returns [PathRelation relation]
    : K_GEO_DISTANCE '(' path=elementPath[element] ',' point=term ')' type=relationType distance=term
        { $relation = PathRelation.geoDistance(path, point, type, distance); }
    | K_GEO_WITHIN '(' path=elementPath[element] ',' polygon=term ')'
        { $relation = PathRelation.geo(path, GeoRestriction.Kind.WITHIN_POLYGON, List.of(polygon)); }
    | K_GEO_WITHIN_BOX '(' path=elementPath[element] ',' southwest=term ',' northeast=term ')'
        { $relation = PathRelation.geo(path, GeoRestriction.Kind.WITHIN_BOX, List.of(southwest, northeast)); }
    ;

/** What can come after the name of a member. */
startOfCondition
    : '=' | '<' | '<=' | '>' | '>=' | '!=' | ':'
    | K_BETWEEN | K_IS | K_IN | K_NOT | K_CONTAINS | K_LIKE | K_REGEX | K_RLIKE | K_FUZZY | K_TOKEN_LIKE | K_TOKEN_REGEX | K_TOKEN_RLIKE | K_TOKEN_FUZZY
    ;

/**
 * What a clause for an element begins with after its parenthesis. A value in parentheses, or one with its type before it, is none.
 */
startOfElementClause
    options { k = 2; }
    : '(' startOfElementClause
    | K_NOT '(' startOfElementClause
    | '=' | '<' | '<=' | '>' | '>=' | '!='
    | documentMember ('.' | '[' | startOfCondition)
    | K_IS (K_NULL | K_MISSING)
    | ':' (STRING_LITERAL | QMARK | ':')
    | (K_TOKEN_LIKE | K_TOKEN_REGEX | K_TOKEN_RLIKE | K_TOKEN_FUZZY) (STRING_LITERAL | QMARK)
    | (K_BETWEEN | K_CONTAINS | K_LIKE | K_REGEX | K_RLIKE | K_FUZZY) (STRING_LITERAL | INTEGER | FLOAT | BOOLEAN | QMARK | '-' | '{' | '(')
    | K_IN ('(' | QMARK)
    | (IDENT '(' documentMember)=> IDENT '(' documentMember documentStep* ')' relationType
    | geoFunction '(' documentMember
    | '[' INTEGER ']'
    ;
