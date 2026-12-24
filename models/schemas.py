"""
Pydantic schemas for SDMX MCP Gateway structured tool outputs.

These schemas define the structured output format for all MCP tools,
enabling automatic validation and JSON Schema generation for the MCP protocol.

Following MCP SDK v2 best practices for structured output support.
"""

from typing import Any, Literal, Optional

from pydantic import BaseModel, Field

# Valid probe_data_url() status values. The tool only ever emits one of these;
# callers (SuggestionResult.original_status, SuggestionProbeResult.status) pass
# them through unchanged.
ProbeStatus = Literal["nonempty", "empty", "error"]

# =============================================================================
# Common/Shared Schemas
# =============================================================================


class PaginationInfo(BaseModel):
    """Pagination metadata for list responses."""

    has_more: bool = Field(description="Whether there are more results available")
    next_offset: Optional[int] = Field(
        default=None, description="Offset for the next page, if available"
    )
    total_pages: int = Field(description="Total number of pages")
    current_page: int = Field(description="Current page number (1-based)")


class FilterInfo(BaseModel):
    """Information about applied filters."""

    keywords_used: list[str] = Field(description="Keywords used for filtering")
    total_before_filter: int = Field(description="Total count before filtering")
    total_after_filter: int = Field(description="Total count after filtering")
    filter_reduced_by: int = Field(description="Number of items filtered out")


class TimeRange(BaseModel):
    """Time period range."""

    start: Optional[str] = Field(default=None, description="Start period")
    end: Optional[str] = Field(default=None, description="End period")


class ErrorResult(BaseModel):
    """Standard error response."""

    error: str = Field(description="Error message")
    details: Optional[str] = Field(default=None, description="Additional error details")


# =============================================================================
# Dataflow Schemas
# =============================================================================


class DataflowSummary(BaseModel):
    """Lightweight dataflow summary for list responses."""

    id: str = Field(description="Dataflow identifier")
    agency: str = Field(
        default="",
        description=(
            "Owning agency ID as reported by the provider. For OECD this is "
            "typically a sub-agency (e.g. 'OECD.STI.STP', 'OECD.EDU.IMEP'); "
            "pass it alongside the id on subsequent structure / data calls."
        ),
    )
    name: str = Field(description="Human-readable name")
    description: str = Field(description="Brief description (may be truncated)")
    structure_url: Optional[str] = Field(
        default=None,
        description=(
            "Full-structure URL (references=all) for this dataflow on the provider: "
            "dataflow, DSD and all codelists in one request. Hand it verbatim to a "
            "downstream SDMX-ML parser such as SDMXerWizard load_schema(url=...)."
        ),
    )


class DataflowListResult(BaseModel):
    """Result from list_dataflows() tool."""

    discovery_level: str = Field(default="overview", description="Discovery workflow level")
    agency_id: str = Field(description="Agency identifier queried")
    total_found: int = Field(description="Total dataflows found (after filtering)")
    showing: int = Field(description="Number of dataflows in this response")
    offset: int = Field(description="Current offset for pagination")
    limit: int = Field(description="Maximum results per page")
    keywords: Optional[list[str]] = Field(default=None, description="Keywords used for filtering")
    dataflows: list[DataflowSummary] = Field(description="List of dataflow summaries")
    pagination: PaginationInfo = Field(description="Pagination information")
    filter_info: Optional[FilterInfo] = Field(
        default=None, description="Filter statistics if keywords were used"
    )
    next_step: str = Field(description="Suggested next action in the discovery workflow")


# =============================================================================
# Structure Schemas
# =============================================================================


class ConceptRef(BaseModel):
    """Reference to a concept within a concept scheme."""

    id: str = Field(description="Concept identifier")
    scheme_id: str = Field(description="Parent ConceptScheme identifier")
    scheme_agency: str = Field(default="", description="ConceptScheme agency")
    scheme_version: str = Field(default="1.0", description="ConceptScheme version")


class RepresentationInfo(BaseModel):
    """Representation of a component (enumerated via codelist or non-enumerated)."""

    is_enumerated: bool = Field(description="True if represented by a codelist")
    codelist_id: Optional[str] = Field(default=None, description="Codelist ID if enumerated")
    codelist_agency: Optional[str] = Field(default=None, description="Codelist agency")
    codelist_version: Optional[str] = Field(default=None, description="Codelist version")
    text_format: Optional[str] = Field(
        default=None,
        description="Text format type if non-enumerated (e.g., 'String', 'ObservationalTimePeriod')",
    )


class ComponentInfo(BaseModel):
    """
    Full SDMX component information (dimension, attribute, or measure).

    Follows the SDMX information model where each component:
    - Has a ConceptIdentity (semantic meaning from a ConceptScheme)
    - Has a Representation (either enumerated via Codelist or non-enumerated)
    """

    id: str = Field(description="Component identifier")
    component_type: str = Field(
        description="Type: 'Dimension', 'TimeDimension', 'Attribute', 'PrimaryMeasure'"
    )
    position: Optional[int] = Field(default=None, description="Position in key (for dimensions)")
    assignment_status: Optional[str] = Field(
        default=None, description="For attributes: 'Mandatory' or 'Conditional'"
    )
    concept: ConceptRef = Field(description="Concept identity reference")
    representation: RepresentationInfo = Field(description="Local representation")


class DimensionInfo(BaseModel):
    """Information about a dataflow dimension."""

    id: str = Field(description="Dimension identifier")
    position: int = Field(description="Position in the SDMX key (0-based)")
    type: str = Field(description="Dimension type (e.g., 'Dimension', 'TimeDimension')")
    codelist: Optional[str] = Field(default=None, description="Associated codelist ID")


class DataflowInfo(BaseModel):
    """Basic dataflow information."""

    id: str = Field(description="Dataflow identifier")
    agency: str = Field(
        default="",
        description=(
            "Owning agency ID. For OECD this is typically a sub-agency "
            "(e.g. 'OECD.CFE.EDS'), and OECD also mirrors flows owned by other "
            "agencies, so it cannot be inferred from the endpoint. Pass it "
            "alongside the id on subsequent structure and data calls."
        ),
    )
    name: str = Field(description="Human-readable name")
    description: str = Field(description="Description")
    version: str = Field(description="Resolved version number")
    structure_url: Optional[str] = Field(
        default=None,
        description=(
            "Full-structure URL (references=all) for this dataflow on the provider, "
            "ready for a downstream SDMX-ML parser such as SDMXerWizard load_schema(url=...)."
        ),
    )


class AttributeDetail(BaseModel):
    """Information about a data structure attribute."""

    id: str = Field(description="Attribute identifier")
    assignment_status: str | None = Field(
        default=None, description="Assignment status (e.g., 'Mandatory', 'Conditional')"
    )


class StructureInfo(BaseModel):
    """Data structure definition information."""

    id: str = Field(description="Structure identifier")
    agency: str = Field(
        default="", description="Agency maintaining the data structure definition"
    )
    version: str = Field(
        default="",
        description=(
            "Version of the data structure definition. This is the DSD's own "
            "version and may differ from the dataflow's."
        ),
    )
    key_template: str = Field(
        description="Template showing dimension order (e.g., '{FREQ}.{GEO}.{INDICATOR}')"
    )
    key_example: str = Field(description="Example key with placeholders")
    dimensions: list[DimensionInfo] = Field(description="List of dimensions in order")
    attributes: list[AttributeDetail] = Field(description="List of attribute details")
    measure: Optional[str] = Field(default=None, description="Primary measure identifier")


class DataflowStructureResult(BaseModel):
    """Result from get_dataflow_structure() tool."""

    discovery_level: str = Field(default="structure", description="Discovery workflow level")
    dataflow: DataflowInfo = Field(description="Dataflow metadata")
    structure: StructureInfo = Field(description="Data structure definition")
    next_steps: list[str] = Field(description="Suggested next actions")
    availability: Optional["DataAvailabilityResult"] = Field(
        default=None,
        description="Actual data availability (codes with data per dimension, time range), "
        "present when the call passed include_availability=True",
    )


# =============================================================================
# Dimension Codes Schemas
# =============================================================================


class CodeInfo(BaseModel):
    """Information about a single code value."""

    id: str = Field(description="Code identifier (use this in queries)")
    name: str = Field(description="Human-readable name")
    description: Optional[str] = Field(default=None, description="Additional description")


class DimensionCodesResult(BaseModel):
    """Result from get_dimension_codes() tool."""

    discovery_level: str = Field(default="dimension_codes", description="Discovery workflow level")
    dataflow_id: str = Field(description="Parent dataflow identifier")
    dimension_id: str = Field(description="Dimension identifier")
    position: int = Field(description="Position in the SDMX key")
    codelist_id: Optional[str] = Field(default=None, description="Source codelist identifier")
    total_codes: int = Field(description="Total codes available")
    showing: int = Field(description="Number of codes in this response")
    search_term: Optional[str] = Field(default=None, description="Search term used for filtering")
    codes: list[CodeInfo] = Field(description="List of code values")
    usage: str = Field(description="How to use these codes in queries")
    example_keys: list[str] = Field(description="Example key construction hints")


# =============================================================================
# Data Availability Schemas
# =============================================================================


class CubeRegion(BaseModel):
    """Represents a region of available data in the data cube."""

    keys: dict[str, list[str]] = Field(description="Dimension values with available data")
    included: bool = Field(default=True, description="Whether this region is included or excluded")


class DataAvailabilityResult(BaseModel):
    """Result from get_data_availability() tool."""

    discovery_level: str = Field(default="availability", description="Discovery workflow level")
    dataflow_id: str = Field(description="Dataflow identifier")
    has_constraint: bool = Field(description="Whether availability constraints exist")
    constraint_id: Optional[str] = Field(
        default=None, description="Constraint identifier if available"
    )
    constraint_type: Optional[str] = Field(
        default=None, description="Actual (confirmed data) or Allowed (schema-permitted)"
    )
    note: Optional[str] = Field(default=None, description="Why the answer is empty, when it is")
    time_range: Optional[TimeRange] = Field(default=None, description="Available time period range")
    cube_regions: list[CubeRegion] = Field(
        default_factory=list, description="Specific data regions available"
    )
    interpretation: list[str] = Field(
        default_factory=list, description="Human-readable interpretation"
    )
    dimension_values_checked: Optional[dict[str, str]] = Field(
        default=None, description="Dimension values that were checked"
    )
    data_exists: Optional[bool] = Field(
        default=None, description="Whether data exists for checked combination"
    )
    observation_count: Optional[int] = Field(
        default=None, description="Observation count if the provider exposes it"
    )
    recommendation: Optional[str] = Field(
        default=None, description="Recommendation based on availability"
    )


class ProgressiveCheckResult(BaseModel):
    """Result from progressive availability checking."""

    discovery_level: str = Field(
        default="progressive_availability", description="Discovery workflow level"
    )
    dataflow_id: str = Field(description="Dataflow identifier")
    checks: list[dict[str, str | int | bool | None]] = Field(
        description="Results of each progressive check"
    )
    summary: str = Field(description="Summary of availability findings")
    recommendation: str = Field(description="Recommended next action")


# =============================================================================
# Validation Schemas
# =============================================================================


class ValidationIssue(BaseModel):
    """A validation error or warning."""

    type: str = Field(description="Issue type: 'error' or 'warning'")
    field: str = Field(description="Field that has the issue")
    message: str = Field(description="Description of the issue")


class InvalidCode(BaseModel):
    """Information about an invalid dimension code."""

    dimension: str = Field(description="Dimension identifier")
    code: str = Field(description="Invalid code value")
    valid_codes_sample: list[str] = Field(description="Sample of valid codes for this dimension")


class ValidationResult(BaseModel):
    """Result from validate_query() tool."""

    valid: bool = Field(description="Whether the query is valid")
    dataflow_id: str = Field(description="Dataflow being validated against")
    key: str = Field(description="Key that was validated")
    errors: list[ValidationIssue] = Field(default_factory=list, description="Validation errors")
    warnings: list[ValidationIssue] = Field(default_factory=list, description="Validation warnings")
    invalid_codes: list[InvalidCode] = Field(
        default_factory=list,
        description="Invalid dimension codes if code validation was performed",
    )
    suggestion: Optional[str] = Field(default=None, description="Suggestion for fixing issues")


# =============================================================================
# Query Building Schemas
# =============================================================================


class KeyBuildResult(BaseModel):
    """Result from build_key() tool."""

    dataflow_id: str = Field(description="Dataflow identifier")
    version: str = Field(description="Resolved dataflow version")
    key: str = Field(description="Constructed SDMX key")
    dimensions_used: dict[str, str] = Field(description="Dimension values that were specified")
    dimensions_wildcard: list[str] = Field(description="Dimensions left as wildcard (all values)")
    key_template: str = Field(description="Template showing dimension positions")
    usage: str = Field(description="How to use this key")


class DataUrlResult(BaseModel):
    """Result from build_data_url() tool."""

    dataflow_id: str = Field(description="Dataflow identifier")
    version: str = Field(description="Resolved dataflow version")
    key: str = Field(description="SDMX key used")
    format: str = Field(description="Output format (csv, json, xml)")
    url: str = Field(description="Complete data retrieval URL")
    dimension_at_observation: str = Field(description="Observation dimension setting")
    time_range: Optional[TimeRange] = Field(
        default=None, description="Time period filter if specified"
    )
    usage: str = Field(description="Instructions for using the URL")
    formats_available: list[str] = Field(
        default=["csv", "json", "xml"], description="Available output formats"
    )
    note: Optional[str] = Field(
        default=None, description="Additional notes (e.g., version resolution)"
    )


# =============================================================================
# Structure Diagram Schemas
# =============================================================================


class StructureNode(BaseModel):
    """A node representing an SDMX structural artifact in the relationship graph."""

    node_id: str = Field(description="Unique node identifier for graph rendering")
    structure_type: str = Field(
        description="Type of structure: 'dataflow', 'datastructure', 'codelist', 'conceptscheme', 'categoryscheme', 'constraint'"
    )
    id: str = Field(description="SDMX artifact identifier")
    agency: str = Field(description="Maintaining agency")
    version: str = Field(description="Version number")
    name: str = Field(description="Human-readable name")
    is_target: bool = Field(
        default=False, description="Whether this is the queried target structure"
    )


class StructureEdge(BaseModel):
    """An edge representing a relationship between two SDMX structures."""

    source: str = Field(description="Source node_id")
    target: str = Field(description="Target node_id")
    relationship: str = Field(
        description="Relationship type: 'defines', 'uses', 'references', 'constrains', 'categorizes'"
    )
    label: Optional[str] = Field(
        default=None, description="Optional label for the edge (e.g., dimension name)"
    )


class StructureDiagramResult(BaseModel):
    """Result from get_structure_diagram() tool with Mermaid visualization."""

    discovery_level: str = Field(
        default="structure_relationships", description="Discovery workflow level"
    )
    target: StructureNode = Field(description="The queried target structure")
    direction: str = Field(description="Direction queried: 'parents', 'children', or 'both'")
    depth: int = Field(description="Traversal depth used")
    nodes: list[StructureNode] = Field(description="All nodes in the relationship graph")
    edges: list[StructureEdge] = Field(description="All edges (relationships) in the graph")
    mermaid_diagram: str = Field(
        description="Ready-to-render Mermaid diagram code showing structure relationships"
    )
    interpretation: list[str] = Field(description="Human-readable explanation of the relationships")
    api_calls_made: int = Field(description="Number of SDMX API calls made")
    note: Optional[str] = Field(default=None, description="Additional notes or warnings")


class DataflowDiagramResult(BaseModel):
    """
    Result from get_dataflow_diagram() tool with SDMX-aware Mermaid visualization.

    Shows the proper SDMX information model hierarchy:
    - Dataflow → DSD
    - DSD → Components (Dimensions, Attributes, Measures)
    - Components → Concepts (from ConceptSchemes)
    - Components → Representations (Codelists or free text)
    """

    discovery_level: str = Field(default="dataflow_diagram", description="Discovery workflow level")
    dataflow_id: str = Field(description="The dataflow identifier")
    dataflow_name: str = Field(description="Human-readable dataflow name")
    dsd_id: str = Field(description="Data Structure Definition identifier")
    dsd_version: str = Field(description="DSD version")
    agency: str = Field(description="Maintaining agency")

    # Components organized by type
    dimensions: list[ComponentInfo] = Field(description="Dimension components")
    attributes: list[ComponentInfo] = Field(description="Attribute components")
    measure: Optional[ComponentInfo] = Field(default=None, description="Primary measure")

    # Referenced structures (deduplicated)
    concept_schemes: list[dict[str, str]] = Field(
        description="ConceptSchemes referenced (id, agency, version, name)"
    )
    codelists: list[dict[str, str]] = Field(
        description="Codelists referenced (id, agency, version, name)"
    )

    # Diagram output
    mermaid_diagram: str = Field(
        description="Ready-to-render Mermaid diagram showing SDMX structure hierarchy"
    )
    interpretation: list[str] = Field(description="Human-readable explanation of the structure")
    api_calls_made: int = Field(description="Number of SDMX API calls made")


# =============================================================================
# Structure Comparison Schemas
# =============================================================================


class ReferenceChange(BaseModel):
    """A change in a structural reference between two versions/structures."""

    structure_type: str = Field(
        description="Type of referenced structure: 'codelist', 'conceptscheme', etc."
    )
    id: str = Field(description="Structure identifier")
    name: Optional[str] = Field(default=None, description="Human-readable name")
    version_a: Optional[str] = Field(
        default=None, description="Version in structure A (None if added in B)"
    )
    version_b: Optional[str] = Field(
        default=None, description="Version in structure B (None if removed)"
    )
    change_type: str = Field(
        description="Type of change: 'added', 'removed', 'version_changed', 'unchanged'"
    )


class CodeChange(BaseModel):
    """A change in a code within a codelist comparison."""

    code_id: str = Field(description="Code identifier")
    name_a: Optional[str] = Field(default=None, description="Name in codelist A")
    name_b: Optional[str] = Field(default=None, description="Name in codelist B")
    change_type: str = Field(
        description="Type of change: 'added', 'removed', 'name_changed', 'unchanged'"
    )


class DimensionChange(BaseModel):
    """A change in a dimension within a DSD comparison."""

    dimension_id: str = Field(description="Dimension identifier")
    position_a: Optional[int] = Field(default=None, description="Position in DSD A")
    position_b: Optional[int] = Field(default=None, description="Position in DSD B")
    codelist_a: Optional[str] = Field(default=None, description="Codelist ID in DSD A")
    codelist_b: Optional[str] = Field(default=None, description="Codelist ID in DSD B")
    codelist_version_a: Optional[str] = Field(default=None, description="Codelist version in DSD A")
    codelist_version_b: Optional[str] = Field(default=None, description="Codelist version in DSD B")
    change_type: str = Field(
        description="Type of change: 'added', 'removed', 'codelist_changed', 'position_changed', 'unchanged'"
    )


class ConceptChange(BaseModel):
    """A change in a concept within a concept scheme comparison."""

    concept_id: str = Field(description="Concept identifier")
    name_a: Optional[str] = Field(default=None, description="Name in concept scheme A")
    name_b: Optional[str] = Field(default=None, description="Name in concept scheme B")
    representation_a: Optional[str] = Field(
        default=None, description="Core representation (codelist) in A"
    )
    representation_b: Optional[str] = Field(
        default=None, description="Core representation (codelist) in B"
    )
    change_type: str = Field(
        description="Type of change: 'added', 'removed', 'representation_changed', 'unchanged'"
    )


class ComparisonSummary(BaseModel):
    """Summary counts of changes between two structures."""

    added: int = Field(default=0, description="Number of items added in B")
    removed: int = Field(default=0, description="Number of items removed from A")
    modified: int = Field(
        default=0,
        description="Number of items modified (version_changed, codelist_changed, name_changed, etc.)",
    )
    unchanged: int = Field(default=0, description="Number of unchanged items")
    total_changes: int = Field(
        default=0, description="Total number of changes (added + removed + modified)"
    )

    # Legacy alias for backward compatibility
    @property
    def version_changed(self) -> int:
        """Alias for modified count (backward compatibility)."""
        return self.modified


class StructureComparisonResult(BaseModel):
    """Result from compare_structures() tool showing differences between two structures."""

    discovery_level: str = Field(
        default="structure_comparison", description="Discovery workflow level"
    )
    structure_a: StructureNode = Field(description="First structure being compared")
    structure_b: StructureNode = Field(description="Second structure being compared")
    comparison_type: str = Field(
        description="Type of comparison: 'version_comparison' or 'cross_structure'"
    )
    structure_type: str = Field(
        default="generic",
        description="Type of structures being compared: 'codelist', 'conceptscheme', 'datastructure', 'dataflow'",
    )

    # Generic reference changes (for dataflow comparisons or fallback)
    reference_changes: list[ReferenceChange] = Field(
        default_factory=list,
        description="Changes in structural references (codelists, concept schemes referenced)",
    )

    # Codelist-specific: code changes
    code_changes: list[CodeChange] = Field(
        default_factory=list, description="Changes in codes (for codelist comparisons)"
    )

    # DSD-specific: dimension changes
    dimension_changes: list[DimensionChange] = Field(
        default_factory=list, description="Changes in dimensions (for DSD comparisons)"
    )

    # Concept scheme-specific: concept changes
    concept_changes: list[ConceptChange] = Field(
        default_factory=list, description="Changes in concepts (for concept scheme comparisons)"
    )

    summary: ComparisonSummary = Field(description="Summary counts of changes")
    mermaid_diff_diagram: Optional[str] = Field(
        default=None,
        description="Mermaid diagram highlighting differences (green=added, red=removed, yellow=changed)",
    )
    interpretation: list[str] = Field(description="Human-readable explanation of the differences")
    api_calls_made: int = Field(description="Number of SDMX API calls made")
    note: Optional[str] = Field(default=None, description="Additional notes or warnings")

    # Legacy alias for backward compatibility
    @property
    def changes(self) -> list[ReferenceChange]:
        """Alias for reference_changes (backward compatibility)."""
        return self.reference_changes


# =============================================================================
# Cross-Dataflow Dimension Comparison Schemas
# =============================================================================


class CodeOverlap(BaseModel):
    """Overlap analysis of actually-used codes for a dimension across two dataflows.

    Codes are sourced from the Actual ContentConstraint (CubeRegion), so they
    reflect real data availability, not just the full codelist definition.
    """

    codelist_a: str = Field(description="Codelist ID for dataflow A (e.g. 'CL_GEO_PICT')")
    codelist_b: str = Field(description="Codelist ID for dataflow B")
    version_a: str | None = Field(default=None, description="Version of codelist A")
    version_b: str | None = Field(default=None, description="Version of codelist B")
    same_codelist: bool = Field(description="Same codelist ID + agency (versions may differ)")
    used_in_a: int = Field(description="Codes actually used in dataflow A")
    used_in_b: int = Field(description="Codes actually used in dataflow B")
    used_in_both: int = Field(description="Codes actually used in both dataflows")
    only_in_a: int = Field(description="Codes used only in dataflow A")
    only_in_b: int = Field(description="Codes used only in dataflow B")
    overlap_pct: float = Field(
        description="used_in_both / max(used_in_a, used_in_b) * 100"
    )
    sample_shared_codes: list[str] = Field(
        default_factory=list, description="Up to 10 shared codes"
    )
    sample_only_in_a: list[str] = Field(
        default_factory=list, description="Up to 5 codes only in A"
    )
    sample_only_in_b: list[str] = Field(
        default_factory=list, description="Up to 5 codes only in B"
    )


class DimensionComparison(BaseModel):
    """Comparison of a single dimension across two dataflows."""

    dimension_id: str
    status: str = Field(description="One of: shared, compatible, unique_to_a, unique_to_b")
    position_a: int | None = None
    position_b: int | None = None
    codelist_a: str | None = None
    codelist_b: str | None = None
    codelist_version_a: str | None = None
    codelist_version_b: str | None = None
    code_overlap: CodeOverlap | None = Field(
        default=None,
        description="Overlap of actually-used codes (from ContentConstraint). "
        "None only when constraint data is unavailable.",
    )


class TimeOverlap(BaseModel):
    """Time period overlap analysis between two dataflows.

    Ranges are sourced from the Actual ContentConstraint TimeRange.
    """

    range_a: TimeRange = Field(description="Time range for dataflow A")
    range_b: TimeRange = Field(description="Time range for dataflow B")
    overlap_start: str | None = Field(
        default=None, description="Start of overlapping period (None if no overlap)"
    )
    overlap_end: str | None = Field(
        default=None, description="End of overlapping period (None if no overlap)"
    )
    has_overlap: bool = Field(description="Whether the time ranges overlap at all")
    overlap_years: float = Field(
        default=0.0, description="Approximate years of overlap (0 if no overlap)"
    )


class DataflowDimensionComparisonResult(BaseModel):
    """Result from compare_dataflow_dimensions()."""

    discovery_level: str = "dataflow_dimension_comparison"
    dataflow_a: str
    dataflow_b: str
    endpoint_a: str = Field(description="Endpoint key used for dataflow A (e.g. 'SPC')")
    endpoint_b: str = Field(description="Endpoint key used for dataflow B (e.g. 'IMF')")
    dataflow_name_a: str = ""
    dataflow_name_b: str = ""
    dimensions: list[DimensionComparison]
    shared_dimensions: list[str] = Field(
        default_factory=list,
        description="Same dim ID, same codelist ID+agency",
    )
    compatible_dimensions: list[str] = Field(
        default_factory=list,
        description="Same dim ID, different codelist",
    )
    join_columns: list[str] = Field(
        default_factory=list,
        description="Recommended join keys",
    )
    time_overlap: TimeOverlap | None = Field(
        default=None,
        description="Time period overlap between the two dataflows. "
        "None when constraint time ranges are unavailable.",
    )
    interpretation: list[str] = Field(default_factory=list)
    api_calls_made: int = 0
    next_steps: list[str] = Field(default_factory=list)


# =============================================================================
# Endpoint Management Schemas
# =============================================================================


class EndpointInfo(BaseModel):
    """Information about an SDMX endpoint."""

    key: Optional[str] = Field(default=None, description="Endpoint key (e.g., 'SPC', 'ECB')")
    name: str = Field(description="Human-readable endpoint name")
    base_url: str = Field(description="API base URL")
    agency_id: str = Field(description="Default agency identifier")
    description: str = Field(description="What data this endpoint provides")
    status: str = Field(default="Active", description="Endpoint status")
    is_current: bool = Field(
        default=False, description="Whether this is the currently active endpoint"
    )


class EndpointListResult(BaseModel):
    """Result from list_available_endpoints() tool."""

    current: str = Field(description="Currently active endpoint key")
    endpoints: list[EndpointInfo] = Field(description="List of available endpoints")
    note: str = Field(description="Usage hint")


# =============================================================================
# Elicitation Schemas
# =============================================================================


class DataQueryConfirmation(BaseModel):
    """Schema for confirming a potentially large data query."""

    proceed: bool = Field(default=False, description="Proceed with the query")
    limit_results: bool = Field(default=True, description="Limit results to avoid large downloads")
    max_observations: int = Field(
        default=10000, description="Maximum number of observations to retrieve"
    )


class DimensionSelectionForm(BaseModel):
    """Schema for selecting dimension values interactively."""

    selected_values: list[str] = Field(
        default_factory=list, description="Selected dimension values"
    )
    include_all: bool = Field(default=False, description="Include all values (wildcard)")


class ElicitationResult(BaseModel):
    """Generic result from an elicitation request."""

    action: str = Field(description="User action: 'accept', 'decline', or 'cancel'")
    data: Optional[dict[str, str | int | bool | None]] = Field(
        default=None, description="User-provided data if accepted"
    )
    message: Optional[str] = Field(default=None, description="Additional message or context")


# =============================================================================
# Discovery Guide Schema
# =============================================================================


class DiscoveryGuideResult(BaseModel):
    """Result from get_discovery_guide() tool."""

    title: str = Field(description="Guide title")
    current_step: int = Field(description="Current step in the workflow")
    total_steps: int = Field(description="Total steps in the workflow")
    steps: list[dict[str, str | int]] = Field(
        description="List of workflow steps with descriptions"
    )
    tips: list[str] = Field(description="Helpful tips for the discovery process")


# =============================================================================
# Query Probing Schemas
# =============================================================================


class DimensionSummary(BaseModel):
    """Summary of observed values for one dimension in a probe result."""

    distinct_count: int = Field(description="Number of distinct values observed")
    sample_values: list[str] = Field(
        default_factory=list, description="Sample of observed values"
    )


class ObservationsResult(BaseModel):
    """Result from get_observations() tool."""

    status: ProbeStatus = Field(
        description="nonempty, empty (no observations match) or error (says nothing about the data)"
    )
    citation: str = Field(
        default="", description="Finished source line with a link; include it with any figure"
    )
    data_url: Optional[str] = Field(
        default=None, description="The query that failed; a successful one is linked in `citation`"
    )
    shared: dict[str, str] = Field(
        default_factory=dict,
        description="Dimensions and attributes (unit, base period, status) true of every row, "
        "as 'CODE: label' where the provider gives labels",
    )
    labels: dict[str, dict[str, str]] = Field(
        default_factory=dict, description="Names of the codes in `rows`, by column, if not there"
    )
    columns: list[str] = Field(default_factory=list, description="Column names of `rows`")
    rows: list[list[Any]] = Field(
        default_factory=list, description="Observations, oldest first within each series"
    )
    observation_count: int = Field(default=0, description="Observations found, before truncation")
    truncated: bool = Field(default=False, description="Whether rows were left out")
    notes: list[str] = Field(default_factory=list, description="Warnings to respect when reporting")


class FindDataResult(BaseModel):
    """Result from find_data() tool."""

    total: int = Field(description="Matching dataflows")
    dataflows: list[dict[str, Any]] = Field(
        description="Best first: id, name and, for the first few, the codes with data by "
        "dimension (or how many there are) and the period covered"
    )
    next: str = Field(description="What to call next")


class DescribeDataResult(BaseModel):
    """Result from describe_data() tool."""

    id: str
    name: Optional[str] = None
    description: Optional[str] = None
    version: Optional[str] = None
    period: Optional[str] = Field(default=None, description="Period covered by the data")
    observations: Optional[int] = None
    dimensions: list[dict[str, Any]] = Field(
        default_factory=list,
        description="In key order: id, codes_with_data, codes_in_codelist and codes with names",
    )
    attributes: Optional[str] = None
    next: Optional[str] = Field(default=None, description="What to call next, or the error")


class SampleObservation(BaseModel):
    """A single observation from the probe sample."""

    dimensions: dict[str, str] = Field(description="Dimension values for this observation")
    value: float | None = Field(default=None, description="Observation value")


class ProbeResult(BaseModel):
    """Result from probe_data_url() tool."""

    status: ProbeStatus = Field(
        description="Probe outcome: 'nonempty' if observations were returned, "
        "'empty' if the query resolved to zero observations, 'error' if the "
        "probe failed (HTTP error, parse failure, etc.)"
    )
    observation_count: int = Field(
        default=0, description="Number of actual observations returned"
    )
    series_count: int = Field(
        default=0, description="Number of distinct series"
    )
    time_period_count: int = Field(
        default=0, description="Number of distinct time period values"
    )
    dimensions: dict[str, DimensionSummary] = Field(
        default_factory=dict,
        description="Summary of observed dimension values",
    )
    attributes: dict[str, list[str]] = Field(
        default_factory=dict,
        description="Distinct non-empty values of the attribute columns in the probed rows "
        "(e.g. UNIT_MEASURE, UNIT_MULT, OBS_STATUS). UNIT_MULT is a power of ten: "
        "'3' means the values are in thousands.",
    )
    has_time_dimension: bool = Field(
        default=False, description="Whether a time dimension was detected"
    )
    geo_dimension_id: str | None = Field(
        default=None, description="Geography dimension ID if detected"
    )
    sample_observations: list[SampleObservation] = Field(
        default_factory=list, description="Bounded sample of observations"
    )
    query_fingerprint: str = Field(
        default="", description="SHA-256 fingerprint of the normalised query"
    )
    data_url: Optional[str] = Field(
        default=None,
        description="The exact data URL that was probed. When the probe was given "
        "dataflow_id + filters, this is the URL build_data_url would return, so it can "
        "be used directly as the dashboard/data URL without a separate build_data_url call.",
    )
    notes: list[str] = Field(
        default_factory=list, description="Diagnostic notes"
    )


# =============================================================================
# Suggestion Schemas
# =============================================================================


class SuggestionProbeResult(BaseModel):
    """Compact probe result embedded in a suggestion."""

    status: ProbeStatus = Field(description="Probe outcome for the suggested query")
    observation_count: int = Field(default=0)
    series_count: int = Field(default=0)
    time_period_count: int = Field(default=0)


class QuerySuggestion(BaseModel):
    """A single non-empty query alternative."""

    rank: int = Field(description="Rank by minimal deviation from original")
    change_summary: str = Field(description="Human-readable description of the change")
    changed_dimensions: list[str] = Field(description="Dimension IDs that were relaxed")
    suggested_data_url: str = Field(description="Complete URL for the suggested query")
    probe_result: SuggestionProbeResult = Field(description="Probe result for this suggestion")


class SuggestionResult(BaseModel):
    """Result from suggest_nonempty_queries() tool."""

    original_status: ProbeStatus = Field(description="Probe status of the original query")
    original_query_fingerprint: str = Field(default="", description="Fingerprint of original")
    suggestions: list[QuerySuggestion] = Field(
        default_factory=list, description="Ranked non-empty alternatives"
    )
    probes_used: int = Field(default=0, description="Number of probes consumed")
    notes: list[str] = Field(default_factory=list, description="Diagnostic notes")


# =============================================================================
# Reference Metadata Schemas
# =============================================================================


class MetadataAttribute(BaseModel):
    """One reference metadata attribute the provider declares for a dataflow.

    `status` separates two answers this project has repeatedly conflated.
    `populated` means the provider published a value. `declared_empty` means
    the attribute was blank throughout the response read: for the whole
    dataflow when no key was supplied, or for the slice queried when one
    was, since a keyed request only reads that slice. Either way it is a
    different statement from the attribute not existing, and the one that
    tells a caller to go and ask the provider. An attribute the provider
    never declared is absent from this list entirely.

    `value` is filled when exactly one distinct value exists and either it
    describes the whole dataflow (`dataflow` or `dataset` scope), or it was
    identical on every data row the query actually returned
    (`all_observed_rows` scope, e.g. SPC's `DF_SDG`, which publishes the
    same value on every per-country row and has no dataflow-wide row at
    all). The second case is a weaker claim than the first: it says nothing
    about rows the query did not return, such as a different key or rows
    beyond a truncated response's row cap, so `drill_down` stays true for
    it even though `value` is filled. Where a value describes one slice
    without appearing on every row read, such as OECD's recommended-uses
    text that differs per country, `value` is null and `drill_down` is
    true, because volunteering one country's text as the dataflow's answer
    is wrong even when only one country has any.
    """

    id: str = Field(description="Attribute identifier")
    path: str = Field(
        description="Full path preserving MSD hierarchy; equals id where there is none"
    )
    label: str | None = Field(default=None, description="Human-readable label")
    status: str = Field(description="populated or declared_empty")
    scope: str | None = Field(
        default=None,
        description=(
            "What the value attaches to: dataflow or partial_key from the MSD "
            "channel; dataset, series or observation from the DSD-attribute "
            "channel; or all_observed_rows, meaning it was identical on every "
            "row this query returned, which is weaker than dataflow: a "
            "provider never marked it unqualified, so rows outside the query "
            "are not covered. Null when declared_empty."
        ),
    )
    value_kind: str = Field(
        default="unknown", description="prose, url, date or unknown"
    )
    distinct_values: int = Field(
        default=0, description="How many distinct values exist; 0 when declared_empty"
    )
    value: str | None = Field(
        default=None,
        description=(
            "The value, when it describes the whole dataflow (scope dataflow "
            "or dataset) or was identical on every row this query returned "
            "(scope all_observed_rows)"
        ),
    )
    language: str | None = Field(
        default=None, description="Language of value, when there is one"
    )
    sample_key_context: dict[str, str] | None = Field(
        default=None,
        description=(
            "One example of the dimension values a partial-key value attaches "
            "to. A sample, not the whole set: use get_metadata_attribute for all."
        ),
    )
    drill_down: bool = Field(
        default=False,
        description="True when get_metadata_attribute would return more than this",
    )


class MetadataCoverage(BaseModel):
    """How much of what the provider declares is actually filled in."""

    declared: int = Field(description="Attributes the provider declares")
    populated: int = Field(description="Attributes carrying at least one value")
    empty: int = Field(description="Attributes declared and left blank")


class MetadataValue(BaseModel):
    """One value of one attribute, with the slice it applies to."""

    value: str = Field(description="Parsed text, markup removed")
    key_context: dict[str, str] | None = Field(
        default=None,
        description="Dimension values this applies to. Null means one of two "
        "different things depending on the channel: from the MSD channel, "
        "null means this value is dataflow-wide; from the DSD-attribute "
        "fallback channel, null means the channel has no per-value key to "
        "report at all, even when the value actually attaches to a series "
        "or observation narrower than the whole dataflow. A note on the "
        "result says which channel supplied the attribute.",
    )
    language: str | None = Field(default=None, description="Language of the value")


class MetadataAttributeValuesResult(BaseModel):
    """Result from get_metadata_attribute(): one attribute, every value."""

    dataflow_id: str = Field(description="Dataflow queried")
    attribute_id: str = Field(description="Attribute queried")
    label: str | None = Field(default=None, description="Human-readable label")
    status: str = Field(
        description=(
            "One of four outcomes, mirroring the populated/declared_empty "
            "vocabulary on MetadataAttribute: 'values' -- the attribute has "
            "values, returned in `values`. 'declared_empty' -- the provider "
            "declares this attribute for this dataflow and published no "
            "value. 'unknown_attribute' -- no such attribute in the "
            "declared set; the declared ids are named in `notes`. "
            "'unestablished' -- no channel resolved to a declared set, so "
            "nothing can be concluded about whether the attribute exists. "
            "This last value must never be rendered as 'no metadata': it is "
            "not an observation that the attribute is absent, only that "
            "this provider's channels could not confirm one way or the "
            "other."
        )
    )
    value_kind: str = Field(default="unknown", description="prose, url, date or unknown")
    values: list[MetadataValue] = Field(default_factory=list, description="Values found")
    total: int = Field(default=0, description="Count of (value, key_context) pairs found")
    distinct_values: int = Field(
        default=0,
        description=(
            "Count of distinct value texts among the values found. `total` "
            "counts (value, key_context) pairs and answers a different "
            "question: three countries publishing the same source "
            "organisation give total: 3, distinct_values: 1. Counted over "
            "the full uncapped set, not the capped 200, so it stays "
            "truthful when `truncated` is true. 0 for the three non-'values' "
            "statuses."
        ),
    )
    truncated: bool = Field(
        default=False, description="True when values holds fewer than total"
    )
    notes: list[str] = Field(default_factory=list, description="Remarks for the caller")


class ReferenceMetadataResult(BaseModel):
    """Result from get_reference_metadata()."""

    dataflow_id: str = Field(description="Dataflow queried")
    agency_id: str = Field(description="Owning agency")
    endpoint: str | None = Field(default=None, description="Endpoint key")
    version: str | None = Field(default=None, description="Resolved version")
    metadata_attributes: list[MetadataAttribute] = Field(
        default_factory=list, description="Reference metadata found"
    )
    coverage: MetadataCoverage | None = Field(
        default=None,
        description="Declared / populated / empty counts from the MSD channel, "
        "the only channel that can see a declared-but-empty attribute; null "
        "when the MSD channel did not answer found on an untruncated read",
    )
    channels: dict[str, str] = Field(
        default_factory=dict,
        description="State of each channel: found, empty, inconclusive, "
        "too_broad, unsupported or skipped",
    )
    notes: list[str] = Field(
        default_factory=list, description="Plain-language remarks for the caller"
    )


# =============================================================================
# Code Mode Schemas
# =============================================================================


class CodeModeCall(BaseModel):
    """One host-function call made by a code-mode script."""

    name: str = Field(description="Host function called (sdmx.<name>)")
    args: str = Field(description="Compact, truncated rendering of the call arguments")
    duration_ms: float = Field(description="Time spent in the call, excluding queueing")
    ok: bool = Field(description="True when the call returned a value")
    error: str | None = Field(
        default=None,
        description="Exception type and message raised by the call, or why it was cancelled",
    )


class CodeModeResult(BaseModel):
    """Result from run_sdmx_script(): one sandboxed script run."""

    status: Literal["ok", "error", "timeout", "limit_exceeded"] = Field(
        description=(
            "'ok' -- the script finished. 'error' -- it raised (syntax error, "
            "uncaught exception); see `error`. 'timeout' -- it exceeded the "
            "wall-clock or execution-time budget; `calls` holds the calls made "
            "so far. 'limit_exceeded' -- it hit the host-call budget or the "
            "memory limit; `result` is set when the script still finished."
        )
    )
    result: Any = Field(
        default=None,
        description="JSON value of the script's trailing expression (null when none)",
    )
    stdout: str = Field(default="", description="Captured print() output, capped")
    stdout_truncated: bool = Field(
        default=False, description="True when print() output exceeded the cap and was cut"
    )
    error: str | None = Field(
        default=None, description="Sandbox traceback or failure message when status is not 'ok'"
    )
    calls: list[CodeModeCall] = Field(
        default_factory=list, description="Host calls in the order they started"
    )
    call_count: int = Field(default=0, description="Host calls started (refused ones excluded)")
    refused_calls: int = Field(
        default=0, description="Host calls refused because the call budget was spent"
    )
    duration_ms: float = Field(description="Wall-clock duration of the whole run")
    next_step: str = Field(description="Suggested next action")


DataflowStructureResult.model_rebuild()
